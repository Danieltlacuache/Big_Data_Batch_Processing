from pyspark.sql.functions import col, avg, sum
from spark_utils import SparkUtils  

def main():
    utils = SparkUtils(app_name="NYC_Taxi_Batch_Pipeline", master_url=None)
    spark = utils.spark

    S3_RAW_INPUT = "s3://big-bata-project-edgs/raw_csv_taxi_data/*.csv"
    S3_ZONE_LOOKUP = "s3://big-bata-project-edgs/taxi+_zone_lookup.csv"
    S3_OUTPUT_PATH = "s3://big-bata-project-edgs/output/taxi_processed/"

    columns_info = [
        ("VendorID", "long"),
        ("tpep_pickup_datetime", "timestamp"),
        ("tpep_dropoff_datetime", "timestamp"),
        ("passenger_count", "long"),
        ("trip_distance", "double"),
        ("RatecodeID", "long"),
        ("store_and_fwd_flag", "string"),
        ("PULocationID", "long"),
        ("DOLocationID", "long"),
        ("payment_type", "long"),
        ("fare_amount", "double"),
        ("extra", "double"),
        ("mta_tax", "double"),
        ("tip_amount", "double"),
        ("tolls_amount", "double"),
        ("improvement_surcharge", "double"),
        ("total_amount", "double"),
        ("congestion_surcharge", "double"),
        ("airport_fee", "double")
    ]
    
    taxi_schema = utils.generate_schema(columns_info)

    print("--- FASE 1: Ingestión de Datos ---")
    df_raw = spark.read.csv(S3_RAW_INPUT, header=True, schema=taxi_schema)
    df_zones = spark.read.csv(S3_ZONE_LOOKUP, header=True, inferSchema=True)

    print("--- FASE 2: Transformaciones (Data Cleaning & Enrichment) ---")
    

    df_clean = df_raw.dropDuplicates()

    df_clean = df_clean.drop("congestion_surcharge", "airport_fee")

    df_clean = df_clean.dropna(subset=["PULocationID", "DOLocationID", "fare_amount"])
    
    df_clean = df_clean.filter((col("trip_distance") > 0) & (col("fare_amount") > 0))


    df_enriched = df_clean.join(df_zones, df_clean.PULocationID == df_zones.LocationID, "left") \
                          .withColumnRenamed("Borough", "Pickup_Borough")


    df_final = df_enriched.groupBy("Pickup_Borough", "VendorID", "payment_type") \
                          .agg(
                              avg("tip_amount").alias("avg_tip"),
                              sum("total_amount").alias("total_revenue")
                          ).orderBy(col("avg_tip").desc())

    print("--- FASE 3: Persistencia de Datos ---")
    df_final.write.mode("overwrite") \
            .partitionBy("Pickup_Borough") \
            .parquet(S3_OUTPUT_PATH)

    print("--- FASE 4: Validación ---")
    df_check = spark.read.parquet(S3_OUTPUT_PATH)
    df_check.show(20)
    
    print(f"Pipeline completado. Resultados en: {S3_OUTPUT_PATH}")

if __name__ == "__main__":
    main()