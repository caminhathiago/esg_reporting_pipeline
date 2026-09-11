import os
import logging
from pathlib import Path
from importlib.resources import files

import pandas as pd
import geopandas as gpd
from shapely.geometry import Point
import boto3
from sqlalchemy import create_engine
from sqlalchemy import MetaData, Table, select, func
from sqlalchemy.dialects.postgresql import insert
from geoalchemy2.shape import from_shape
from dotenv import load_dotenv

load_dotenv()

def setup_logger(log_path="logs/etl_pipeline.log"):

    Path(log_path).parent.mkdir(
        parents=True,
        exist_ok=True
    )

    LOGGER = logging.getLogger("etl_pipeline")
    LOGGER.setLevel(logging.INFO)

    # Prevent duplicate messages if setup_logger() is called again
    if LOGGER.handlers:
        return LOGGER

    formatter = logging.Formatter(
        "%(asctime)s - %(levelname)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )

    # Print logs to command line
    console_handler = logging.StreamHandler()
    console_handler.setLevel(logging.INFO)
    console_handler.setFormatter(formatter)

    # Save logs to file
    file_handler = logging.FileHandler(log_path)
    file_handler.setLevel(logging.INFO)
    file_handler.setFormatter(formatter)

    LOGGER.addHandler(console_handler)
    LOGGER.addHandler(file_handler)

    return LOGGER

LOGGER = setup_logger(log_path="logs/etl_pipeline.log")

def get_s3_client():

    access_key = os.getenv("AWS_S3_ACCESS_KEY_ID")
    secret_key = os.getenv("AWS_S3_SECRET_ACCESS_KEY")

    return boto3.client(
        "s3",
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
    )

def s3_object_exists(s3, bucket, key):

    try:

        s3.head_object(
            Bucket=bucket,
            Key=key
        )

        return True

    except s3.exceptions.ClientError as error:

        if error.response["Error"]["Code"] == "404":
            return False

        raise

def load_csv_from_s3(file_name):
    """Load a CSV file from S3 into a pandas DataFrame."""

    # define environment variables for s3 accessing
    bucket = os.getenv("AWS_S3_BUCKET")
    incoming_prefix = os.getenv("AWS_S3_INCOMING_PREFIX", "")

    # generate file key with expected prefix
    file_key = f"{incoming_prefix}{file_name}"

    # connect to s3
    s3 = get_s3_client()

    # retrieve file object from s3
    obj = s3.get_object(
        Bucket=bucket,
        Key=file_key,
    )

    # return dataframe from csv
    return pd.read_csv(obj["Body"])

def validate_records(df):
    # Return valid records and rejected records with reasons
    
    # Rules to check:
    # - missing address_id
    null_address_id = df.loc[df['address_id'].isnull()]
    null_address_id['reason'] = 'null address_id'

    # - duplicate address_id
    duplicate_address_id = df.loc[df.duplicated(subset='address_id')]
    duplicate_address_id['reason'] = 'duplicate address_id'
    
    # - missing latitude/longitude
    null_lat_lon = df.loc[df['latitude'].isnull() | df['longitude'].isnull()] 
    null_lat_lon['reason'] = 'missing latitude/longitude'

    # - latitude outside 25 to 50
    # - longitude outside -130 to -65
    latlon_outside_boundaries = df.loc[~df['latitude'].between(25,50) | ~df['longitude'].between(-130,-65)]
    latlon_outside_boundaries['reason'] = 'latitude/longitude outside boundaries'

    # concatenating all rejected records and dropping duplicates
    rejected_records = pd.concat(
        [
            null_address_id,
            duplicate_address_id,
            null_lat_lon, 
            latlon_outside_boundaries
        ]
    ).drop_duplicates()

    # excluding rejected records from the original dataframe
    df = df.loc[~df.index.isin(rejected_records.index)]

    return df, rejected_records

def transform_records(df):
    # Trim strings, standardize state, create geometry

    # trim strings    
    str_cols = df.dtypes.loc[df.dtypes=='object'].index.values
    for col in str_cols:
        df[col] = df[col].str.strip()

    # standardize state
    us_states = files("esg_etl").joinpath("data/us_states.json")

    # create case-insensitive mapping
    state_mapping = {
        k.lower(): v
        for k, v in us_states.items()
    }

    # convert state values
    df["state"] = (
        df["state"]
        .str.strip()
        .str.lower()
        .map(state_mapping)
        .fillna(df["state"].str.strip().str.upper())
    )    

    # create geometry
    df["geometry"] = df.apply(
        lambda row: Point(row["longitude"], row["latitude"]),
        axis=1
    )

    # converting dataframe to GeoDataFrame with EPSG:4326 coordinate reference system
    gdf = gpd.GeoDataFrame(df, geometry="geometry", crs="EPSG:4326")

    return gdf

def compose_email_alert(alert_type, **kwargs):
        # n_processed, n_rejected, rejection_rate, rejection_threshold, context):

    valid_alert_types = ("high_rejection", "two_days_missing")

    if alert_type not in valid_alert_types:
        raise ValueError(f"alert_type must be in {valid_alert_types}")

    if alert_type == "high_rejection":
        return f"""
                    <h3>High rejection rate detected</h3>

                    <p>
                        The nightly address ETL detected a rejection rate
                        above the 5% threshold.
                    </p>

                    <ul>
                        <li>Total records: {kwargs['n_processed'] + kwargs['n_rejected']}</li>
                        <li>Rejected records: {kwargs['n_rejected']}</li>
                        <li>Rejection rate: {kwargs['rejection_rate']:.2%}</li>
                        <li>Threshold: {kwargs['rejection_threshold']:.0%}</li>
                        <li>Run date: {kwargs['context']["logical_date"]:%Y-%m-%d}</li>
                    </ul>

                    <p>
                        The pipeline will continue processing the valid records.
                    </p>
                    """

    elif alert_type == "two_days_missing":
        return f"""
                <h3>No new input data detected</h3>

                <p>
                    The expected address input file has not been found
                    for two consecutive days or more.
                </p>

                <ul>
                    <li>
                        Today's expected file:
                        {kwargs['today_file_name']}
                    </li>
                    <li>
                        Previous day's expected file:
                        {kwargs['previous_file_name']}
                    </li>
                    <li>
                        Run date:
                        {kwargs['run_date']:%Y-%m-%d}
                    </li>
                </ul>

                <p>
                    The ETL pipeline has been stopped because no new
                    input data is available.
                </p>
                """

def connect_to_postgis():
    # Create a connection to the PostGIS database using SQLAlchemy
    engine = create_engine(
        f"postgresql+psycopg://"
        f"{os.getenv('DB_USER')}:{os.getenv('DB_PASSWORD')}"
        f"@{os.getenv('DB_HOST')}:{os.getenv('DB_PORT')}"
        f"/{os.getenv('DB_NAME')}"
    )
    return engine

def load_to_postgis(gdf, engine):
    """Insert new addresses and update existing addresses."""

    metadata = MetaData()

    current_addresses = Table(
        "current_addresses",
        metadata,
        schema="public",
        autoload_with=engine
    )

    gdf = gdf.copy()

    records = gdf.to_dict(orient="records")

    # convert shapely geometries to WKT for PostGIS
    for record in records:
        record["geometry"] = from_shape(record["geometry"], srid=4326)

    # generating list of address_ids to check for existing records
    address_ids = gdf["address_id"].tolist()

    with engine.begin() as conn:

        # find which IDs from this CSV already exist
        existing_ids = set(
            conn.execute(
                select(current_addresses.c.address_id)
                .where(current_addresses.c.address_id.in_(address_ids))
            ).scalars()
        )

        # build upsert
        stmt = insert(current_addresses).values(records)

        stmt = stmt.on_conflict_do_update(
            index_elements=["address_id"],
            set_={
                "street_number": stmt.excluded.street_number,
                "street_name": stmt.excluded.street_name,
                "city": stmt.excluded.city,
                "state": stmt.excluded.state,
                "zip": stmt.excluded.zip,
                "latitude": stmt.excluded.latitude,
                "longitude": stmt.excluded.longitude,
                "geometry": stmt.excluded.geometry,
                "updated_at": func.now(),
            }
        )

        conn.execute(stmt)

    # compute inserted and updated counts
    inserted = len(address_ids) - len(existing_ids)
    updated = len(existing_ids)

    return inserted, updated

# def write_log_summary(df, rejected_records, output_path):
#     # Save pipeline summary information to text
#     pass


if __name__ == "__main__":
   
    LOGGER.info("Starting ETL pipeline")

    # Load incoming file
    LOGGER.info("Loading addresses_sample.csv")
    # df = load_csv_from_s3(file_name="addresses_sample.csv")
    df = pd.read_csv("tests/addresses_sample.csv")

    # Validate
    LOGGER.info("Validating records")
    df, rejected_records = validate_records(df)

    # Transform
    LOGGER.info("Transforming records")
    gdf = transform_records(df)

    LOGGER.info("Processed rows: %d records", len(gdf))
    LOGGER.info("Rejected rows: %d records", len(rejected_records))

    # Establish database connection string
    LOGGER.info("Connecting to PostgreSQL/PostGIS")
    engine = connect_to_postgis()

    # Load
    LOGGER.info("Loading records into PostgreSQL/PostGIS")
    inserted, updated = load_to_postgis(gdf, engine)

    LOGGER.info("Database load completed")
    LOGGER.info("Inserted records: %d", inserted)
    LOGGER.info("Updated records: %d", updated)

    # Log summary
    # This pre-defined function is no longer needed as the logging is already handled by the logger
    # write_log_summary(gdf, rejected_records, output_path="logs/")

    LOGGER.info("ETL pipeline completed successfully")
    print("ETL pipeline run complete.")
