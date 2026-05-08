from pyspark.sql import SparkSession
import sys
import os

spark_jobs_path = "/opt/bitnami/spark/spark_jobs"
if not os.path.exists(spark_jobs_path):
    spark_jobs_path = "/opt/airflow/spark_jobs"
sys.path.append(spark_jobs_path)
try:
    from aggregation_jobs import process_gold
except ImportError as e:
    print(f"Error importing aggregation_jobs: {e}")
    sys.exit(1)

if __name__ == "__main__":
    if len(sys.argv) < 4:
        print("Usage: gold_pipeline.py <silver_ev_path> <silver_yt_path> <gold_path>")
        sys.exit(1)
        
    silver_ev = sys.argv[1]
    silver_yt = sys.argv[2]
    gold_target = sys.argv[3]
    
    spark = SparkSession.builder \
        .appName("GoldAggregationPipeline") \
        .getOrCreate()
        
    print("Starting Gold processing...")
    process_gold(spark, silver_ev, silver_yt, gold_target)
    
    spark.stop()
