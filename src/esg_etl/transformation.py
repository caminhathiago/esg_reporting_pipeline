import pandas as pd
import geopandas as gpd
from shapely.geometry import Point

def transform_records(df):
    # Trim strings, standardize state, create geometry

    # trim strings    
    str_cols = df.dtypes.loc[df.dtypes=='object'].index.values
    for col in str_cols:
        df[col] = df[col].str.strip()

    # standardize state
    import json
    with open('config/us_states.json') as f:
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
