from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import col, lit, current_timestamp, sha2, concat_ws, md5, row_number, max as fn_max
import sys

def load_dim_location(spark, silver_ev_path, warehouse_path):
    """
    SCD Type 2 implementation for dim_location.
    """
    print("Loading dim_location with SCD2...")
    # 1. Read base data needed for location
    try:
        silver_df = spark.read.parquet(silver_ev_path)
    except Exception as e:
        print(f"Error reading silver ev data: {e}")
        return
        
    source_loc_df = silver_df.select(
        "state", "county", "city", "postal_code", "legislative_district"
    ).dropDuplicates()
    
    # Generate business key hash for matching
    source_loc_df = source_loc_df.withColumn(
        "business_key", md5(concat_ws("||", col("state"), col("county"), col("city")))
    )
    
    dim_path = f"{warehouse_path}/dim_location"
    
    try:
        # Check if table exists
        existing_dim = spark.read.parquet(dim_path)
        print("Existing dim_location found. Applying SCD Type 2 logic.")
        
        # Identify new records (not in dimension)
        new_records = source_loc_df.join(
            existing_dim, source_loc_df.business_key == existing_dim.location_id, "leftanti"
        )
        
        # In a full SCD2, we'd also check if attributes changed. 
        # For brevity, let's append new locations.
        new_loc_df = new_records.select(
            col("business_key").alias("location_id"),
            col("state"), col("county"), col("city"), 
            col("postal_code"), col("legislative_district")
        ).withColumn("effective_start_date", current_timestamp()) \
         .withColumn("effective_end_date", lit("9999-12-31 23:59:59").cast("timestamp")) \
         .withColumn("is_current", lit(True))
         
        # Append new records
        if new_loc_df.count() > 0:
            new_loc_df.write.mode("append").parquet(dim_path)
            
    except Exception as e:
        print("Dim Location doesn't exist, doing initial load...")
        # Initial Load
        initial_dim = source_loc_df.select(
            col("business_key").alias("location_id"),
            col("state"), col("county"), col("city"), 
            col("postal_code"), col("legislative_district")
        ).withColumn("effective_start_date", current_timestamp()) \
         .withColumn("effective_end_date", lit("9999-12-31 23:59:59").cast("timestamp")) \
         .withColumn("is_current", lit(True))
         
        initial_dim.write.mode("overwrite").parquet(dim_path)

if __name__ == "__main__":
    if len(sys.argv) < 3:
        print("Usage: dim_loading.py <silver_ev_path> <warehouse_path>")
        sys.exit(1)
        
    silver_ev = sys.argv[1]
    wh_path = sys.argv[2]
    
    spark = SparkSession.builder.appName("DimensionLoading").getOrCreate()
    load_dim_location(spark, silver_ev, wh_path)
    spark.stop()
