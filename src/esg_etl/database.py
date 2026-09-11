import os

from sqlalchemy import create_engine
from sqlalchemy import MetaData, Table, select, func
from sqlalchemy.dialects.postgresql import insert

from geoalchemy2.shape import from_shape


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