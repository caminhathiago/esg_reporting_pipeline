import os
import logging
from pathlib import Path
from importlib.resources import files
from datetime import timedelta
import io

import pandas as pd
import geopandas as gpd
import folium
from shapely.geometry import Point
import boto3
from sqlalchemy import create_engine, text
from sqlalchemy import MetaData, Table, select, func
from sqlalchemy.dialects.postgresql import insert
from geoalchemy2.shape import from_shape
from dotenv import load_dotenv

load_dotenv()

# global variables
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET")
AWS_S3_INCOMING_PREFIX = os.getenv("AWS_S3_INCOMING_PREFIX")
AWS_S3_PROCESSED_PREFIX = os.getenv("AWS_S3_PROCESSED_PREFIX")
AWS_S3_REJECTED_PREFIX = os.getenv("AWS_S3_REJECTED_PREFIX")
AWS_S3_SUMMARY_PREFIX = os.getenv("AWS_S3_SUMMARY_PREFIX")
AWS_S3_CLIMATE_PREFIX = os.getenv("AWS_S3_CLIMATE_PREFIX")
AWS_S3_STATUS_PREFIX = os.getenv("AWS_S3_STATUS_PREFIX")
EMAIL_ALERTS_TO = os.getenv("EMAIL_ALERTS_TO")
CARTO_API_KEY = os.getenv("CARTO_API_KEY")

def setup_logger_etl(log_path="logs/etl_pipeline.log"):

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

def setup_logger_dag():
    logger = logging.getLogger("etl_pipeline")
    logger.setLevel(logging.INFO)
    logger.propagate = True
    return logger

LOGGER = setup_logger_dag()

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

        s3.head_object(Bucket=bucket, Key=key)

        return True

    except s3.exceptions.ClientError as error:

        if error.response["Error"]["Code"] == "404":
            return False

        raise

def check_for_file_etl(run_date):

    # Generate today's file name and s3 Key
    today_file_name = f"addresses_{run_date:%Y%m%d}.csv"
    today_file_key = f"{AWS_S3_INCOMING_PREFIX}{today_file_name}"

    LOGGER.info("Checking for input file: %s", today_file_key)

    # Initializing s3 client
    s3 = get_s3_client()

    # Check if today's file exist
    if s3_object_exists(s3, AWS_S3_BUCKET, today_file_key):
        LOGGER.info("Input file found: s3://%s/%s", AWS_S3_BUCKET, today_file_key)

        return {
            "status": "available",
            "file_name": today_file_name,
            "file_key": today_file_key,
        }

    # Today's file is missing
    LOGGER.warning("Input file not found: %s", today_file_key)

    # Check yesterday's file
    previous_date = run_date - timedelta(days=1)
    previous_file_name = f"addresses_{previous_date:%Y%m%d}.csv"
    previous_file_key = f"{AWS_S3_INCOMING_PREFIX}{previous_file_name}"

    previous_file_exists = s3_object_exists(s3, AWS_S3_BUCKET, previous_file_key)

    # Both files are missing, then status equals "missing_consecutive_days",
    # which will trigger an alert and failing the DAG
    if not previous_file_exists:

        message = "Input file not found for 2 consecutive days or more."

        LOGGER.error(message)

        return {
            "status": "missing_consecutive_days",
            "file_name": today_file_name,
            "file_key": today_file_key,
            "previous_file_name": previous_file_name,
            "previous_file_key": previous_file_key,
            "message": message,
        }

    # Only today's file is missing
    message = f"Input file not found: {today_file_name}"

    LOGGER.warning("Input file is missing for today, but the previous day's file exists.")

    LOGGER.warning("No alert will be sent yet. A second consecutive missing day will trigger an alert.")

    return {
        "status": "missing_today",
        "file_name": today_file_name,
        "file_key": today_file_key,
        "previous_file_name": previous_file_name,
        "previous_file_key": previous_file_key,
        "message": message,
    }

def load_csv_from_s3(file_name):

    # define environment variables for s3 accessing
    bucket = os.getenv("AWS_S3_BUCKET")
    incoming_prefix = os.getenv("AWS_S3_INCOMING_PREFIX", "")

    # generate file key with expected prefix
    file_key = f"{incoming_prefix}{file_name}"

    # connect to s3
    s3 = get_s3_client()

    # retrieve file object from s3
    obj = s3.get_object(Bucket=bucket, Key=file_key)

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
    us_states_path = files("esg_etl").joinpath("data/us_states.json")

    import json
    with us_states_path.open("r", encoding="utf-8") as f:
        us_states = json.load(f)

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

def validate_and_transform_etl(file_name, rejection_threshold=0.05,):

    LOGGER.info("Starting validation and transformation for %s", file_name)

    # --------------------------------------------------------------
    # Load input file

    LOGGER.info("Loading file: %s", file_name)

    df = load_csv_from_s3(file_name)

    LOGGER.info("Loaded %d records from %s", len(df), file_name)

    # --------------------------------------------------------------
    # Validate records

    valid_df, rejected_records = validate_records(df)

    LOGGER.info("Validation completed: %d valid, %d rejected", len(valid_df), len(rejected_records))

    # --------------------------------------------------------------
    # Transform valid records

    gdf = transform_records(valid_df)

    LOGGER.info("Transformation completed: %d records", len(gdf))

    # --------------------------------------------------------------
    # Calculate rejection rate
    

    n_processed = len(gdf)
    n_rejected = len(rejected_records)
    n_total = len(df)

    rejection_rate = n_rejected / n_total if n_total > 0 else 0

    LOGGER.info("Rejection rate: %.2f%%", rejection_rate * 100)

    # --------------------------------------------------------------
    # Determine whether rejection threshold was exceeded

    high_rejection_rate = rejection_rate > rejection_threshold

    if high_rejection_rate:
        LOGGER.warning("High rejection rate detected: %.2f%%", rejection_rate * 100)
    else:
        LOGGER.info("Rejection rate is within acceptable limits")

    # --------------------------------------------------------------
    # Store temporary files on S3

    processed_key = f"{AWS_S3_PROCESSED_PREFIX}{file_name.replace('.csv', '.parquet')}"
    rejected_key = f"{AWS_S3_REJECTED_PREFIX}{file_name}"

    s3 = get_s3_client()

    # Write processed as GeoParquet
    buffer = io.BytesIO()
    gdf.to_parquet(buffer, index=False)
    buffer.seek(0)
    s3.put_object(Bucket=AWS_S3_BUCKET, Key=processed_key, Body=buffer.getvalue())

    LOGGER.info("Processed data written to s3://%s/%s", AWS_S3_BUCKET, processed_key)

    # Write rejected records as CSVs
    if not rejected_records.empty:

        rejected_csv = rejected_records.to_csv(index=False)
        s3.put_object(Bucket=AWS_S3_BUCKET, Key=rejected_key, Body=rejected_csv.encode("utf-8"))

        LOGGER.info("Rejected records written to s3://%s/%s", AWS_S3_BUCKET, rejected_key)

    # --------------------------------------------------------------
    # Return workflow result

    return {
        "file_name": file_name,
        "processed_key": processed_key,
        "rejected_key": rejected_key,
        "processed": n_processed,
        "rejected": n_rejected,
        "total": n_total,
        "rejection_rate": rejection_rate,
        "high_rejection_rate": high_rejection_rate,
        "rejection_threshold": rejection_threshold,
    }

def compose_email_alert(alert_type, **kwargs):
    # Composes custom email alert contents based on alert type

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
    # Upsert records to a PostgreSQL/PostGIS database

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

def load_to_database_etl(processed_key):
    # Reads a temporary GeoParquet file stored on S3 and loads it into a PostgreSQL/PostGIS database

    # Load valid rows into current_addresses
    LOGGER.info("Loading processed data from s3://%s/%s", AWS_S3_BUCKET, processed_key)

    # --------------------------------------------------------------
    # Read processed GeoParquet from S3

    s3 = get_s3_client()

    obj = s3.get_object(Bucket=AWS_S3_BUCKET, Key=processed_key)

    gdf = gpd.read_parquet(io.BytesIO(obj["Body"].read()))

    LOGGER.info("Loaded %d records from processed Parquet", len(gdf))

    # --------------------------------------------------------------
    # Connect to PostGIS

    LOGGER.info("Connecting to PostgreSQL/PostGIS")

    engine = connect_to_postgis()

    # --------------------------------------------------------------
    # Load data into current_addresses

    inserted, updated = load_to_postgis(gdf, engine)

    LOGGER.info("PostGIS load completed: %d inserted, %d updated", inserted, updated)


    return {
        "inserted": inserted,
        "updated": updated,
    }

def write_log_summary(file_name, total, processed, rejected, rejection_rate, inserted, updated, output_path):

    summary_contents = f"""
        Address ETL run summary
        ------------------------
        File:             {file_name}
        Total records:    {total}
        Processed:        {processed}
        Rejected:         {rejected}
        Rejection rate:   {rejection_rate:.2%}
        Inserted:         {inserted}
        Updated:          {updated}
    """.strip()

    #save txt file to logs
    with open(output_path, "w", encoding="utf-8") as file:
        file.write(summary_contents)

    return summary_contents

def log_summary_etl(
    validation_result,
    load_result,
    output_path,
):
    file_name = validation_result["file_name"]
    total = validation_result["total"]
    processed = validation_result["processed"]
    rejected = validation_result["rejected"]
    rejection_rate = validation_result["rejection_rate"]

    inserted = load_result["inserted"]
    updated = load_result["updated"]

    summary = write_log_summary(
        file_name=file_name,
        total=total,
        processed=processed,
        rejected=rejected,
        rejection_rate=rejection_rate,
        inserted=inserted,
        updated=updated,
        output_path=output_path,
    )

    LOGGER.info(summary)

    return summary

def load_sql(filename):
    sql_path = files("esg_etl.database.sql").joinpath(filename)

    with sql_path.open("r", encoding="utf-8") as file:
        return file.read()

def load_climate_risk_map_data():

    LOGGER.info("Loading data to feed interactive maps...")

    engine = connect_to_postgis()

    LOGGER.info("Loading US states...")
    
    states_gdf = gpd.read_postgis(
        """
        SELECT state_code, state_name, geom
        FROM us_states
        """,
        engine,
        geom_col="geom",
    )

    LOGGER.info(f"Loaded {len(states_gdf)} states")

    LOGGER.info("Loading climate-risk zones...")

    risk_zones_gdf = gpd.read_postgis(
        """
        SELECT id, risk_type, status, geom
        FROM climate_risk_zones
        """,
        engine,
        geom_col="geom",
    )

    LOGGER.info(f"Loaded {len(risk_zones_gdf)} climate-risk zones")

    LOGGER.info("Loading addresses...")

    addresses_gdf = gpd.read_postgis(
        """
        SELECT
            address_id, city, state, zip, geometry
        FROM current_addresses
        """,
        engine,
        geom_col="geometry",
    )

    LOGGER.info(f"Loaded {len(addresses_gdf)} addresses")

    return states_gdf, risk_zones_gdf, addresses_gdf

def generate_climate_risk_map(
    states_gdf,
    risk_zones_gdf,
    addresses_gdf,
    risk_type,
    run_date
):
    risk_zones = risk_zones_gdf[risk_zones_gdf["risk_type"] == risk_type].copy()

    # centre from risk zones
    minx, miny, maxx, maxy = risk_zones.total_bounds
    map_center = [
        (miny + maxy) / 2,
        (minx + maxx) / 2,
    ]

    carto_tiles = (
        "https://{s}.basemaps.cartocdn.com/"
        "rastertiles/voyager/{z}/{x}/{y}.png"
        f"?key={CARTO_API_KEY}"
    )

    m = folium.Map(
        location=map_center,
        zoom_start=4,
        tiles=None,
    )

    folium.TileLayer(
        tiles=carto_tiles,
        name="CARTO Voyager",
        attr=(
            '&copy; <a href="https://www.openstreetmap.org/copyright">'
            "OpenStreetMap</a> contributors, "
            '&copy; <a href="https://carto.com/attributions">'
            "CARTO</a>"
        ),
        subdomains="abcd",
        max_zoom=20,
    ).add_to(m)

    # US States -------------------------------------------------------
    folium.GeoJson(
        states_gdf.to_json(),
        name="US States",
        style_function=lambda feature: {
            "fillColor": "#0084FF",
            "color": "#555555",
            "weight": 0.8,
            "fillOpacity": 0.15,
        },
    ).add_to(m)

    # Climate-risk zones ---------------------------------------------
    status_colors = {
    "high": "red",
    "moderate": "yellow",
    "low": "green",
}

    for status, color in status_colors.items():

        status_zones = risk_zones[
            risk_zones["status"] == status
        ].copy()

        if status_zones.empty:
            continue

        folium.GeoJson(
            status_zones.to_json(),
            name=f"{status.title()} risk",
            style_function=lambda feature, color=color: {
                "fillColor": color,
                "color": color,
                "weight": 2,
                "fillOpacity": 0.4,
            },
            tooltip=folium.GeoJsonTooltip(
                fields=["risk_type", "status", "id"],
                aliases=["Risk type", "Status", "Zone ID"],
            ),
        ).add_to(m)

    # Addresses ---------------------------------------------------
    for _, row in addresses_gdf.iterrows():

        point = row.geometry

        folium.CircleMarker(
            location=[
                point.y,
                point.x,
            ],
            radius=3,
            popup=(
                f"Address ID: {row['address_id']}<br>"
                f"City: {row['city']}<br>"
                f"State: {row['state']}<br>"
                f"ZIP: {row['zip']}"
            ),
            fill=True,
            fill_opacity=0.8,
        ).add_to(m)

    # Layer control ---------------------------------------------------------

    folium.LayerControl().add_to(m)

    # Legend ---------------------------------------------------------

    map_risk_type = {
    "flood": "Flood Risk",
    "heat": "Heat Risk",
    }

    legend_path = files("esg_etl.data").joinpath("interactive_map_legend.html")

    with legend_path.open("r", encoding="utf-8") as file:
        legend_html = file.read()

    legend_html = legend_html.format(climate_risk_mapping=map_risk_type[risk_type])

    m.get_root().html.add_child(folium.Element(legend_html))

    # save html to S3 ---------------------------------------------------
    map_html_key = f"climate/{risk_type}_risk_zones_interactive_map_{run_date:%Y%m%d}.html"

    s3 = get_s3_client()

    s3.put_object(
        Bucket=AWS_S3_BUCKET,
        Key=map_html_key,
        Body=m.get_root().render().encode("utf-8"),
        ContentType="text/html",
    )

    return m

def generate_esg_report_etl(total_addresses, run_date):

    # Connect to PostGIS
    engine = connect_to_postgis()

    # --------------------------------------------------------------
    # Run pre-defined queries to support analysis

    risk_counts = pd.read_sql(
        load_sql("risk_counts_with_zeros.sql"),
        engine
    )

    exposure = pd.read_sql(
        load_sql("overall_climate_exposure.sql"),
        engine
    )

    climate_risk_zones = pd.read_sql(
                load_sql("climate_risk_zones.sql"),
                engine
            )

    states_in_climate_risk_zones = pd.read_sql(
        load_sql("states_in_climate_risk_zones.sql"),
        engine
    )

   
    # --------------------------------------------------------------
    # Extract climate-risk metrics

    # compute climate-risk types, statuses, codes, counts, states
    # and counts of addresses by type and status, as well as percenteges

    climate_risk_types = ", ".join(climate_risk_zones['risk_type'].unique())
    climate_risk_types_count = len(climate_risk_zones['risk_type'].unique())

    climate_risk_status= ", ".join(climate_risk_zones['status'].unique())
    climate_risk_status_count = len(climate_risk_zones['status'].unique())

    climate_risk_zones_codes = ", ".join("CRZ" + climate_risk_zones['id'].astype(str))

    risk_counts = {
        (row["risk_type"], row["status"]): int(row["address_count"])
        for _, row in risk_counts.iterrows()
    }

    states_in_climate_risk_zones_unique = states_in_climate_risk_zones['state_code'].unique()
    states_in_climate_risk_zones_count = len(states_in_climate_risk_zones_unique)

    flood_high = risk_counts[("flood", "high")]
    flood_moderate = risk_counts[("flood", "moderate")]
    flood_low = risk_counts[("flood", "low")]

    heat_high = risk_counts[("heat", "high")]
    heat_moderate = risk_counts[("heat", "moderate")]
    heat_low = risk_counts[("heat", "low")]

    climate_priority_addresses = int(
        exposure.loc[0, "climate_priority_addresses"]
    )

    climate_priority_percentage = (
        climate_priority_addresses / total_addresses * 100
        if total_addresses > 0
        else 0
    )

    # --------------------------------------------------------------
    # Generate report

    report = f"""
Climate and ESG Risk Summary
=============================

Run date: {run_date:%Y-%m-%d}

Climate Risk Zones (latest published)
------------------


Climate Risk Zone codes: {climate_risk_zones_codes}

Types: {climate_risk_types}
Types Count: {climate_risk_types_count}

Status: {climate_risk_status}
Status Count: {climate_risk_status_count} 

States containing CRZ: {", ".join(states_in_climate_risk_zones_unique)}
States containing CRZ Count: {states_in_climate_risk_zones_count}


Address coverage
----------------
Valid addresses processed:                         {total_addresses:,}
Addresses in moderate/high climate-risk zones:    {climate_priority_addresses:,}
Percentage exposed:                                {climate_priority_percentage:.2f}%

Flood risk
----------
High risk:                                         {flood_high:,}
Moderate risk:                                     {flood_moderate:,}
Low risk:                                          {flood_low:,}

Heat risk
---------
High risk:                                         {heat_high:,}
Moderate risk:                                     {heat_moderate:,}
Low risk:                                          {heat_low:,}

Operational interpretation
---------------------------
{states_in_climate_risk_zones_count} states contain at least one type
of climate risk zone, with {climate_priority_percentage:.2f}% of valid addresses
are located within moderate or high climate-risk zones. Flood risk 
includes {flood_high:,} high-risk locations, while {heat_high:,} locations 
are classified as high heat risk.

These results identify locations where climate exposure may need to
be considered when prioritising service delivery, operational planning,
and resource allocation. High-risk locations should be considered for
closer monitoring as part of ongoing ESG and climate-risk management.
""".strip()

    LOGGER.info("Climate and ESG report generated:\n%s", report)

    # --------------------------------------------------------------
    # Save report to S3

    summary_key = f"climate/climate_esg_summary_{run_date:%Y%m%d}.txt"

    s3 = get_s3_client()

    s3.put_object(
        Bucket=AWS_S3_BUCKET,
        Key=summary_key,
        Body=report.encode("utf-8"),
        ContentType="text/plain",
    )

    LOGGER.info("Climate and ESG report saved to s3://%s/%s", AWS_S3_BUCKET, summary_key)

    return {
        "summary_key": summary_key,
        "climate_priority_addresses": climate_priority_addresses,
        "climate_priority_percentage": climate_priority_percentage,
    }



if __name__ == "__main__":

    LOGGER = setup_logger_etl(log_path="logs/etl_pipeline.log")

    LOGGER.info("Starting ETL pipeline")

    # --------------------------------------------------------------
    # Run configuration

    run_date = pd.Timestamp.now()
    file_name = "addresses_sample.csv"

    rejection_threshold = 0.05

    # --------------------------------------------------------------
    # Check input file

    LOGGER.info("Checking for input file")

    file_result = check_for_file_etl(run_date)

    if file_result["status"] != "available":

        LOGGER.error("ETL stopped: %s", file_result["message"])

        raise RuntimeError(file_result["message"])
    
    file_name = file_result["file_name"]

    # --------------------------------------------------------------
    # Validate and transform

    LOGGER.info("Validating and transforming %s", file_name)

    validation_result = validate_and_transform_etl(
        file_name=file_name,
        rejection_threshold=rejection_threshold,
    )

    # --------------------------------------------------------------
    # Report validation results

    LOGGER.info("Processed rows: %d", validation_result["processed"])
    LOGGER.info("Rejected rows: %d", validation_result["rejected"])
    LOGGER.info("Rejection rate: %.2f%%", validation_result["rejection_rate"] * 100)

    # --------------------------------------------------------------
    # Load into PostgreSQL/PostGIS

    LOGGER.info("Loading records into PostgreSQL/PostGIS")

    load_result = load_to_database_etl(processed_key=validation_result["processed_key"])

    LOGGER.info("Database load completed")
    LOGGER.info("Inserted records: %d", load_result["inserted"])
    LOGGER.info("Updated records: %d", load_result["updated"])

    # --------------------------------------------------------------
    # Generate ESG report

    LOGGER.info("Generating climate and ESG report")

    esg_result = generate_esg_report_etl(
        total_addresses=validation_result["processed"],
        run_date=run_date,
    )

    LOGGER.info("ESG report generated: %s", esg_result["summary_key"])

    # --------------------------------------------------------------
    # Write ETL run summary

    output_path = f"logs/{file_name}_log_summary.txt"

    log_summary_etl(
        validation_result=validation_result,
        load_result=load_result,
        output_path=output_path,
    )

    LOGGER.info("ETL pipeline completed successfully")

    print("ETL pipeline run complete.")