import requests
import pandas as pd
import logging
from time import sleep

def ingest_taxi_data(**context):
    url = "https://data.cityofnewyork.us/resource/t29m-gskq.csv"
    local_path = "/tmp/nyc_taxi_raw.csv"
    max_retries = 3
    
    for attempt in range(max_retries):
        try:
            logging.info(f"Attempt {attempt + 1}: Downloading NYC Taxi data...")
            with requests.get(url, stream=True, timeout=30) as r:
                r.raise_for_status()
                with open(local_path, 'wb') as f:
                    for chunk in r.iter_content(chunk_size=8192):
                        f.write(chunk)
            break
        except requests.exceptions.RequestException as e:
            if attempt == max_retries - 1:
                raise e
            logging.warning(f"Download failed, retrying... {e}")
            sleep(5)

    # Validate row count using pandas
    df = pd.read_csv(local_path)
    row_count = len(df)
    
    if row_count < 1000:
        raise ValueError(f"Data validation failed: File has only {row_count} rows.")
        
    logging.info(f"Successfully downloaded {row_count} rows.")
    
    # Return path to push to XCom automatically
    return local_path