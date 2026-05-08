from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit
import sys

def load_dim_time(spark, warehouse_path):
    """
    Load dim_time as a calendar dimension.
    """
    print("Loading dim_time...")

    # Generate years from 2000 to 2030
    years = list(range(2000, 2031))
    time_data = []
    for year in years:
        time_data.append({
            "time_id": year,
            "year": year,
            "month": 1,  # Default
            "day": 1,    # Default
            "date_iso": f"{year}-01-01"
        })

    from pyspark.sql.types import StructType, StructField, IntegerType, StringType
    schema = StructType([
        StructField("time_id", IntegerType(), True),
        StructField("year", IntegerType(), True),
        StructField("month", IntegerType(), True),
        StructField("day", IntegerType(), True),
        StructField("date_iso", StringType(), True)
    ])

    time_df = spark.createDataFrame(time_data, schema)

    dim_path = f"{warehouse_path}/dim_time"

    try:
        existing_dim = spark.read.parquet(dim_path)
        print("Existing dim_time found. Checking for new years.")

        # Find new years
        new_years = time_df.join(
            existing_dim, time_df.time_id == existing_dim.time_id, "leftanti"
        )

        if new_years.count() > 0:
            new_years.write.mode("append").parquet(dim_path)
            print(f"Added {new_years.count()} new years.")
        else:
            print("No new years to add.")

    except Exception as e:
        print("Dim time doesn't exist, doing initial load...")
        time_df.write.mode("overwrite").parquet(dim_path)

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: dim_time_loading.py <warehouse_path>")
        sys.exit(1)

    wh_path = sys.argv[1]

    spark = SparkSession.builder.appName("DimTimeLoading").getOrCreate()
    load_dim_time(spark, wh_path)
    spark.stop()