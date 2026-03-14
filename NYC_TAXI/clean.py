import pandas as pd
import logging

def clean_taxi_data(**context):
    ti = context['task_instance']
    raw_path = ti.xcom_pull(task_ids='ingest')
    
    df = pd.read_csv(raw_path)
    
    # --- จุดสำคัญ: Normalize column names ---
    # ลบช่องว่าง และเปลี่ยนเป็นตัวเล็กทั้งหมด
    df.columns = [c.strip().lower() for c in df.columns]
    
    logging.info(f"Normalized Columns: {df.columns.tolist()}")
    initial_rows = len(df)
    logging.info(f"Initial rows: {initial_rows}")
    
    # 1. Fare amount filters (ใช้ชื่อตัวเล็กตามที่เราแก้)
    df = df[(df['fare_amount'] > 0) & (df['fare_amount'] <= 500)]
    
    # 2. Distance filters
    df = df[(df['trip_distance'] > 0) & (df['trip_distance'] <= 100)]
    
    # 3. Location ID filter (เปลี่ยนเป็นตัวเล็กตามมาตรฐาน API)
    # ใช้ pulocationid และ dolocationid
    if 'pulocationid' in df.columns and 'dolocationid' in df.columns:
        df = df[df['pulocationid'].between(1, 263) & df['dolocationid'].between(1, 263)]
    else:
        logging.warning("Location ID columns not found, skipping location filter.")
    
    # 4. Drop Nulls
    cols_to_check = ['fare_amount', 'trip_distance', 'tpep_pickup_datetime']
    df = df.dropna(subset=cols_to_check)
    
    # 5. Parse Datetime
    df['tpep_pickup_datetime'] = pd.to_datetime(df['tpep_pickup_datetime'])
    df['tpep_dropoff_datetime'] = pd.to_datetime(df['tpep_dropoff_datetime'])
    
    clean_path = "/tmp/nyc_taxi_clean.csv"
    df.to_csv(clean_path, index=False)
    
    logging.info(f"Cleaning complete. Remaining rows: {len(df)}")
    return clean_path