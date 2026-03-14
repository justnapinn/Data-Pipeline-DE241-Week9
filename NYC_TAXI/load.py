import pandas as pd
import logging
from sqlalchemy import create_engine
from airflow.models import Variable

def load_taxi_model(**context):
    # ดึงค่าจาก task_id 'transform' (ไม่ต้องระบุ key)
    csv_path = context['ti'].xcom_pull(task_ids='transform') 
    
    if not csv_path:
        raise FileNotFoundError("Could not find transformed_csv_path in XCom.")
    # 2. Load data with pandas
    df = pd.read_csv(csv_path)
    # Ensure pickup_datetime is a datetime object for dimension extraction
    df['pickup_datetime'] = pd.to_datetime(df['pickup_datetime'])

    # 3. Connect to MySQL using Airflow Variables
    host = Variable.get("MYSQL_HOST")
    user = Variable.get("MYSQL_USER")
    pw = Variable.get("MYSQL_PASS")
    db = Variable.get("MYSQL_DB")
    
    # Create SQLAlchemy engine
    engine = create_engine(f"mysql+pymysql://{user}:{pw}@{host}/{db}")

    # 4. Create and populate star-schema tables
    
    # --- dim_time ---
    # Extract unique time attributes from the pickup_datetime
    dim_time = pd.DataFrame()
    dim_time['pickup_datetime'] = df['pickup_datetime'].unique()
    dim_time['hour'] = dim_time['pickup_datetime'].dt.hour
    dim_time['day'] = dim_time['pickup_datetime'].dt.day
    dim_time['day_name'] = dim_time['pickup_datetime'].dt.day_name()
    dim_time['is_weekend'] = dim_time['pickup_datetime'].dt.dayofweek >= 5
    dim_time['time_id'] = range(1, len(dim_time) + 1)

    # --- dim_payment ---
    # Create a unique lookup for payment types
    dim_payment = df[['payment_type']].drop_duplicates().reset_index(drop=True)
    dim_payment['payment_id'] = range(1, len(dim_payment) + 1)

    # --- fact_trips ---
    # Map foreign keys back to the main dataframe
    fact_trips = df.merge(dim_time[['pickup_datetime', 'time_id']], on='pickup_datetime')
    fact_trips = fact_trips.merge(dim_payment, on='payment_type')

    # Select measures and FKs
    fact_cols = [
        'time_id', 'payment_id', 'passenger_count', 'trip_distance', 
        'fare_amount', 'trip_duration_minutes', 'speed_mph', 'fare_per_mile'
    ]
    fact_trips = fact_trips[fact_cols]

    # 5. Write to MySQL with chunked writes
    schema_map = {
        'dim_time': dim_time,
        'dim_payment': dim_payment,
        'fact_trips': fact_trips
    }

    for table_name, table_df in schema_map.items():
        table_df.to_sql(
            name=table_name,
            con=engine,
            if_exists='replace',
            index=False,
            chunksize=1000
        )
        
        # 6. Log row counts
        logging.info(f"Successfully loaded {len(table_df)} rows into {table_name}")

    logging.info("Taxi model load completed successfully.")