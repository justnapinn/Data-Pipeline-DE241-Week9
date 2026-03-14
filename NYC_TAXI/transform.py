import pandas as pd
import logging
import os

def transform_taxi_data(**context):
    """
    Transform function: Calculates new features and renames columns
    to match the star schema requirements in load_taxi_model.
    """
    ti = context['task_instance']
    
    # 1. Pull the path from the 'clean' task
    clean_path = ti.xcom_pull(task_ids='clean')
    if not clean_path:
        raise FileNotFoundError("Could not find clean_csv_path from XCom.")
    
    logging.info(f"Loading clean data from: {clean_path}")
    df = pd.read_csv(clean_path, parse_dates=['tpep_pickup_datetime', 'tpep_dropoff_datetime'])
    
    # 2. Computed Features
    # คำนวณระยะเวลาการเดินทางเป็นนาที
    df['trip_duration_minutes'] = (df['tpep_dropoff_datetime'] - df['tpep_pickup_datetime']).dt.total_seconds() / 60.0
    
    # ป้องกันการหารด้วยศูนย์ (Duration ต้องมากกว่า 0)
    df = df[df['trip_duration_minutes'] > 0]
    
    # คำนวณความเร็วเฉลี่ย (Speed MPH) และ ค่าโดยสารต่อไมล์ (Fare per Mile)
    df['speed_mph'] = df['trip_distance'] / (df['trip_duration_minutes'] / 60.0)
    
    # ป้องกันการหารด้วยศูนย์ในกรณี trip_distance เป็น 0
    df['fare_per_mile'] = df.apply(lambda row: row['fare_amount'] / row['trip_distance'] if row['trip_distance'] > 0 else 0, axis=1)

    # 3. Filters: กรองข้อมูลที่ผิดปกติออก (เช่น ความเร็วเกิน 80 mph หรือเดินทางน้อยกว่า 1 นาที)
    df = df[(df['speed_mph'] <= 80) & (df['trip_duration_minutes'] >= 1)]
    
    # 4. RENAME COLUMNS (สำคัญมาก: เพื่อแก้ KeyError ในขั้นตอน Load)
    # เปลี่ยนชื่อ tpep_pickup_datetime ให้เป็น pickup_datetime ตามที่ load.py ต้องการ
    df = df.rename(columns={
        'tpep_pickup_datetime': 'pickup_datetime',
        'tpep_dropoff_datetime': 'dropoff_datetime'
    })
    
    # 5. Save transformed data
    output_path = "/tmp/nyc_taxi_transformed.csv"
    df.to_csv(output_path, index=False)
    
    # 6. Log descriptive statistics
    logging.info("Transformation complete. Descriptive Statistics:")
    logging.info(f"\n{df[['trip_duration_minutes', 'speed_mph', 'fare_per_mile']].describe()}")
    logging.info(f"Total rows after transformation: {len(df)}")
    
    # คืนค่า path เพื่อให้ Airflow เก็บไว้ใน XCom (return_value)
    return output_path