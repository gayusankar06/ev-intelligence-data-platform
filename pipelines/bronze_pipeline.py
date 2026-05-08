from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, ArrayType
import sys
import glob
import os

def load_to_bronze(source_dir, hdfs_dest):
    """
    Reads local JSON files and writes them to the Bronze layer in HDFS as append-only.
    Uses predefined schema to avoid memory issues with schema inference.
    """
    spark = SparkSession.builder \
        .appName("BronzeIngestionPipeline") \
        .config("spark.mongodb.input.uri", "mongodb://127.0.0.1/test.coll") \
        .getOrCreate()
        
    print(f"Reading from local source: {source_dir}")
    
    # Define schema explicitly to avoid inference issues
    schema = StructType([
        StructField("vin_1_10", StringType(), True),
        StructField("county", StringType(), True),
        StructField("city", StringType(), True),
        StructField("state", StringType(), True),
        StructField("zip_code", StringType(), True),
        StructField("model_year", StringType(), True),
        StructField("make", StringType(), True),
        StructField("model", StringType(), True),
        StructField("ev_type", StringType(), True),
        StructField("cafv_type", StringType(), True),
        StructField("electric_range", StringType(), True),
        StructField("legislative_district", StringType(), True),
        StructField("dol_vehicle_id", StringType(), True),
        StructField("geocoded_column", StringType(), True),  # Store as string to avoid complex parsing
        StructField("electric_utility", StringType(), True),
        StructField("_2020_census_tract", StringType(), True),
        StructField("ingestion_timestamp", StringType(), True),
        StructField("source_system", StringType(), True),
        StructField("api_endpoint", StringType(), True),
        StructField("extraction_batch_id", StringType(), True)
    ])
    
    # Get all JSON files
    json_files = glob.glob(f"{source_dir}/*.json")
    print(f"Found {len(json_files)} JSON files to process")
    
    if not json_files:
        print(f"No JSON files found in {source_dir}")
        return
    
    # Read all files with predefined schema
    try:
        df = spark.read \
            .schema(schema) \
            .option("multiline", "true") \
            .json(json_files)
        
        count = df.count()
        print(f"Loaded {count} records from {len(json_files)} files")
        
        # Write to HDFS in append mode
        df.write.mode("append").format("json").save(hdfs_dest)
        print(f"Successfully appended {count} raw data records to {hdfs_dest}")
        
    except Exception as e:
        print(f"Error in Bronze load: {e}")
        import traceback
        traceback.print_exc()
        raise e

if __name__ == "__main__":
    if len(sys.argv) < 3:
        print("Usage: bronze_pipeline.py <local_source_dir> <hdfs_dest_dir>")
        sys.exit(1)
        
    local_source = sys.argv[1]
    hdfs_target = sys.argv[2]
    
    load_to_bronze(local_source, hdfs_target)
