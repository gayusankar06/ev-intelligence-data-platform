from pyspark.sql import DataFrame
from pyspark.sql.functions import count, avg, col, desc

def aggregate_ev_adoption_by_region(df: DataFrame) -> DataFrame:
    """
    Aggregates EV counts and average electric range by State and County.
    """
    agg_df = df.groupBy("state", "county") \
               .agg(
                   count("*").alias("vehicle_count"),
                   avg("electric_range").alias("avg_electric_range")
               ) \
               .orderBy(desc("vehicle_count"))
    return agg_df

def aggregate_ev_model_popularity(df: DataFrame) -> DataFrame:
    """
    Aggregates EV model counts to find the most popular models.
    """
    agg_df = df.groupBy("make", "model") \
               .agg(count("*").alias("model_count")) \
               .orderBy(desc("model_count"))
    return agg_df

def aggregate_youtube_sentiment(df: DataFrame) -> DataFrame:
    """
    Summarizes YouTube sentiment data by category/topic.
    """
    # Create a derived topic from tags if necessary, or just group by category
    agg_df = df.groupBy("category") \
               .agg(
                   count("video_id").alias("video_count"),
                   avg("sentiment_score").alias("avg_sentiment_score"),
                   avg("views").alias("avg_views"),
                   avg("likes").alias("avg_likes")
               )
    return agg_df

def process_gold(spark_session, silver_ev_path, silver_yt_path, gold_path):
    print("Reading Silver EV Data")
    ev_df = spark_session.read.parquet(silver_ev_path)
    
    print("Reading Silver YouTube Data")
    # For now, if yt path doesn't exist, ignore or catch exception
    try:
        yt_df = spark_session.read.parquet(silver_yt_path)
        yt_summary = aggregate_youtube_sentiment(yt_df)
        yt_summary.write.mode("overwrite").parquet(f"{gold_path}/ev_public_sentiment_summary")
        print("Written Gold YouTube Summary")
    except Exception as e:
        print(f"Skipping YouTube Aggregation due to: {e}")
        
    region_agg = aggregate_ev_adoption_by_region(ev_df)
    model_agg = aggregate_ev_model_popularity(ev_df)
    
    region_agg.write.mode("overwrite").parquet(f"{gold_path}/ev_adoption_by_region")
    model_agg.write.mode("overwrite").parquet(f"{gold_path}/ev_model_popularity")
    print("Written Gold EV summaries")

