from pyspark.sql import DataFrame
from pyspark.sql.functions import col, current_timestamp, year, month, lit, expr
import sys
import os

# Add data_quality path so it can import validation_checks
data_quality_path = "/opt/bitnami/spark/data_quality"
if not os.path.exists(data_quality_path):
    data_quality_path = "/opt/airflow/data_quality"
sys.path.append(data_quality_path)
try:
    from validation_checks import run_ev_silver_checks, remove_duplicates
except ImportError:
    print("Warning: Could not import validation_checks.")

def clean_ev_data(df: DataFrame) -> DataFrame:
    """
    Cleans EV Population data:
    1. Standardizes column names
    2. Drops duplicates
    3. Trims whitespaces
    4. Casts datatypes
    """
    # Standardize column names (lowercase, replace spaces)
    clean_df = df
    for c in clean_df.columns:
        clean_df = clean_df.withColumnRenamed(c, c.strip().lower().replace(" ", "_"))
        
    # Cast basic numeric formats
    if "electric_range" in clean_df.columns:
        clean_df = clean_df.withColumn("electric_range", col("electric_range").cast("int"))
    if "model_year" in clean_df.columns:
        clean_df = clean_df.withColumn("model_year", col("model_year").cast("int"))
        
    # Drop full duplicates
    clean_df = clean_df.dropDuplicates()
    
    return clean_df

def process_silver_ev(spark_session, bronze_path, silver_path):
    """
    Reads from Bronze, cleans, validates, and partitions into Silver.
    """
    print(f"Reading EV Bronze data from: {bronze_path}")
    raw_df = spark_session.read.json(bronze_path)
    
    # 1. Clean
    cleaned_df = clean_ev_data(raw_df)
    
    # 2. Add ingestion timestamps and partition columns
    processed_df = cleaned_df.withColumn("ingestion_timestamp", current_timestamp()) \
                             .withColumn("year", year("ingestion_timestamp")) \
                             .withColumn("month", month("ingestion_timestamp"))
                             
    # Some rows might missing state, fill with 'Unknown' so partition doesn't fail
    if "state" not in processed_df.columns:
        processed_df = processed_df.withColumn("state", lit("Unknown"))
    else:
        processed_df = processed_df.fillna("Unknown", subset=["state"])
        
    # 3. Validate Data Quality
    try:
        if 'run_ev_silver_checks' in globals():
            run_ev_silver_checks(processed_df)
    except Exception as e:
        print(f"Data Quality Validation Failed: {e}")
        # In a real environment we might route to a dead-letter queue. 
        # Here we just raise to fail the job.
        raise e
        
    # 4. Write to Silver (Parquet format, Partitioned)
    print(f"Writing to Silver at: {silver_path}")
    processed_df.write \
        .mode("overwrite") \
        .partitionBy("year", "month", "state") \
        .format("parquet") \
        .save(silver_path)

    print("Successfully processed EV data to Silver.")
   
def process_silver_youtube(spark_session, bronze_path, silver_path):
    """
    Process YouTube sentiment data to Silver
    """
    raw_df = spark_session.read.json(bronze_path)
    clean_df = raw_df.dropDuplicates()
    
    processed_df = clean_df.withColumn("ingestion_timestamp_parsed", col("ingestion_timestamp").cast("timestamp")) \
                           .withColumn("year", year("ingestion_timestamp_parsed")) \
                           .withColumn("month", month("ingestion_timestamp_parsed"))
                           
    processed_df.write.mode("overwrite").format("parquet").save(silver_path)
    print("Successfully processed YouTube data to Silver.")
