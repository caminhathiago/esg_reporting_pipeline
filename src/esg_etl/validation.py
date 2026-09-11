import pandas as pd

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