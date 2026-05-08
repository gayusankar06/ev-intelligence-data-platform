from pyspark.sql import SparkSession
from pyspark.sql.functions import col, md5, concat_ws, year, lit
import sys

def load_fact_ev_adoption(spark, silver_ev_path, gold_yt_summary_path, warehouse_path):
    """
    Loads fact_ev_adoption table by generating surrogate keys.
    """
    print("Loading fact_ev_adoption...")
    
    # 1. Read Silver EV data
    try:
        ev_df = spark.read.parquet(silver_ev_path)
    except Exception as e:
        print(f"Error reading silver ev data: {e}")
        return
        
    # Generate business keys for looking up dimensions
    fact_df = ev_df.withColumn(
        "location_id", md5(concat_ws("||", col("state"), col("county"), col("city")))
    ).withColumn(
        "vehicle_id", md5(col("vin_1_10"))
    ).withColumn(
        "model_id", md5(concat_ws("||", col("make"), col("model"), col("model_year")))
    ).withColumn(
        "fact_id", md5(concat_ws("||", col("vin_1_10"), col("state")))
    )
    
    # Read Sentiment metrics
    try:
        yt_df = spark.read.parquet(gold_yt_summary_path)
        # Average sentiment out of all categories as a baseline or join if mapped by topic
        # For simplicity, assign an average sentiment score to the model or base it on a macro score
        avg_sentiment = yt_df.agg({"avg_sentiment_score": "avg"}).collect()[0][0]
        if avg_sentiment is None: avg_sentiment = 0.0
    except Exception as e:
        print("Could not load sentiment data, defaulting to NULL.")
        avg_sentiment = None
        
    fact_df = fact_df.withColumn("sentiment_score", lit(avg_sentiment))
    
    # Select Fact Schema columns
    final_fact = fact_df.select(
        "fact_id",
        "location_id",
        "vehicle_id",
        "model_id",
        col("model_year").alias("time_id"), # using model_year integer as time_id proxy
        col("electric_range").cast("int"),
        "sentiment_score",
        lit(0.0).alias("base_msrp"),  # Not available in data
        # Partition columns
        col("year").alias("registration_year"),
        col("state").alias("registration_state")
    )
    
    # Write to fact table path with partitions
    fact_path = f"{warehouse_path}/fact_ev_adoption"
    print(f"Writing Fact Table to {fact_path}")
    final_fact.write.mode("overwrite").partitionBy("registration_year", "registration_state").parquet(fact_path)
    print("Fact loaded successfully!")

if __name__ == "__main__":
    if len(sys.argv) < 4:
        print("Usage: fact_loading.py <silver_ev_path> <gold_yt_summary_path> <warehouse_path>")
        sys.exit(1)
        
    silver_ev = sys.argv[1]
    gold_yt = sys.argv[2]
    wh_path = sys.argv[3]
    
    spark = SparkSession.builder.appName("FactLoading").config("spark.sql.sources.partitionOverwriteMode", "dynamic").getOrCreate()
    load_fact_ev_adoption(spark, silver_ev, gold_yt, wh_path)
    spark.stop()
