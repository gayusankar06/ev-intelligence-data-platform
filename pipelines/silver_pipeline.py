from pyspark.sql import SparkSession
import sys
import os

# Append spark_jobs path for both Spark container and Airflow container layouts
spark_jobs_path = "/opt/bitnami/spark/spark_jobs"
if not os.path.exists(spark_jobs_path):
    spark_jobs_path = "/opt/airflow/spark_jobs"
sys.path.append(spark_jobs_path)
try:
    from cleaning_jobs import process_silver_ev, process_silver_youtube
except ImportError as e:
    print(f"Error importing cleaning_jobs: {e}")
    sys.exit(1)

if __name__ == "__main__":
    if len(sys.argv) < 3:
        print("Usage: silver_pipeline.py <dataset_type> <bronze_path> <silver_path>")
        sys.exit(1)
        
    dataset_type = sys.argv[1]
    bronze_path = sys.argv[2]
    silver_path = sys.argv[3]
    
    spark = SparkSession.builder \
        .appName("SilverProcessingPipeline") \
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic") \
        .getOrCreate()
        
    print(f"Running Silver pipeline for dataset: {dataset_type}")
    
    if dataset_type == "ev":
        process_silver_ev(spark, bronze_path, silver_path)
    elif dataset_type == "youtube":
        process_silver_youtube(spark, bronze_path, silver_path)
    else:
        print(f"Unknown dataset type: {dataset_type}")
        sys.exit(1)
        
    spark.stop()
