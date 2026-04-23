import pandas as pd
import numpy as np
from faker import Faker
import random
import os
import boto3
import time

fake = Faker()
s3_client = boto3.client('s3')

def generate_dirty_taxi_batch_hybrid(year, month, batch_size=250000):
    start_date = pd.to_datetime(f'{year}-{month:02d}-01')
    end_date = pd.to_datetime(f'{year+1}-01-01' if month == 12 else f'{year}-{month+1:02d}-01')
    

    pickups = [fake.date_time_between_dates(datetime_start=start_date, datetime_end=end_date) for _ in range(batch_size)]
    flags = [fake.random_element(elements=('Y', 'N')) for _ in range(batch_size)]
    
    df = pd.DataFrame({
        'tpep_pickup_datetime': pickups,
        'store_and_fwd_flag': flags
    })
    
    df['tpep_dropoff_datetime'] = df['tpep_pickup_datetime'] + pd.to_timedelta(np.random.randint(3, 90, size=batch_size), unit='m')
    df['VendorID'] = np.random.choice([1, 2], size=batch_size)
    df['passenger_count'] = np.random.randint(1, 7, size=batch_size)
    df['trip_distance'] = np.round(np.random.uniform(0.5, 40.0, size=batch_size), 2)
    df['RatecodeID'] = np.random.choice([1, 2, 3, 4, 5, 6], size=batch_size)
    
    df['PULocationID'] = np.random.randint(1, 266, size=batch_size).astype(float)
    df['DOLocationID'] = np.random.randint(1, 266, size=batch_size).astype(float)
    df['payment_type'] = np.random.choice([1, 2, 3, 4], size=batch_size)
    
    df['fare_amount'] = np.round(np.random.uniform(3.0, 150.0, size=batch_size), 2)
    df['extra'] = np.random.choice([0.0, 0.5, 1.0], size=batch_size)
    df['mta_tax'] = 0.5
    df['tip_amount'] = np.round(np.random.uniform(0.0, 25.0, size=batch_size), 2)
    df['tolls_amount'] = np.random.choice([0.0, 0.0, 6.12, 12.24], size=batch_size)
    df['improvement_surcharge'] = 0.3
    
    df['total_amount'] = df['fare_amount'] + df['extra'] + df['mta_tax'] + df['tip_amount'] + df['tolls_amount'] + df['improvement_surcharge']
    
    mask_dist = np.random.rand(batch_size) < 0.02
    df.loc[mask_dist, 'trip_distance'] = np.random.choice([0.0, -5.5, -10.0], size=mask_dist.sum())

    mask_fare = np.random.rand(batch_size) < 0.01
    df.loc[mask_fare, 'fare_amount'] = np.random.choice([0.0, -2.5], size=mask_fare.sum())
    df.loc[mask_fare, 'total_amount'] = df.loc[mask_fare, 'fare_amount'] + df.loc[mask_fare, 'extra'] + df.loc[mask_fare, 'mta_tax'] + df.loc[mask_fare, 'tip_amount'] + df.loc[mask_fare, 'tolls_amount'] + df.loc[mask_fare, 'improvement_surcharge']

    df.loc[np.random.rand(batch_size) < 0.02, 'PULocationID'] = np.nan
    df.loc[np.random.rand(batch_size) < 0.02, 'DOLocationID'] = np.nan
    
    df['congestion_surcharge'] = np.nan
    df['airport_fee'] = np.nan
    
    duplicates = df.sample(frac=0.01, replace=True)
    df = pd.concat([df, duplicates], ignore_index=True)
    
    return df

def generate_36_months(bucket_name, s3_prefix):
    years = [2017, 2018, 2019]
    batches_per_month = 28 
    batch_size = 250000
    total_size_bytes = 0
    
    start_time_global = time.time()

    for year in years:
        for month in range(1, 13):
            file_name = f"yellow_tripdata_{year}-{month:02d}.csv"
            local_path = f"/tmp/{file_name}"
            s3_path = f"{s3_prefix}{file_name}"
            
            print(f"\n[+] Generando datos usando Faker para {year}-{month:02d}...")
            if os.path.exists(local_path): os.remove(local_path)
                
            for b in range(batches_per_month):
                df_batch = generate_dirty_taxi_batch_hybrid(year, month, batch_size)
                
                df_batch['PULocationID'] = df_batch['PULocationID'].astype('Int64')
                df_batch['DOLocationID'] = df_batch['DOLocationID'].astype('Int64')
                
                df_batch.to_csv(local_path, mode='a', header=(b == 0), index=False)
                
            file_size = os.path.getsize(local_path)
            s3_client.upload_file(local_path, bucket_name, s3_path)
            total_size_bytes += file_size
            os.remove(local_path)
            
            print(f" Subido {file_name} | Tamaño: {file_size / (1024**2):.2f} MB | Acumulado: {total_size_bytes / (1024**3):.2f} GB")
    
    end_time = time.time()
    print(f"\nDatos Faker subidos exitosamente en {(end_time - start_time_global)/60:.2f} minutos")

if __name__ == "__main__":
    MY_BUCKET = "big-bata-project-edgs"
    S3_PREFIX = "raw_csv_taxi_data/"
    
    generate_36_months(MY_BUCKET, S3_PREFIX)