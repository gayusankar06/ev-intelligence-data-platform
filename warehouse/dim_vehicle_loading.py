from pyspark.sql import SparkSession
from pyspark.sql.functions import col, md5
import sys

def load_dim_vehicle(spark, silver_ev_path, warehouse_path):
    """
    Load dim_vehicle from silver EV data.
    """
    print("Loading dim_vehicle...")
    try:
        silver_df = spark.read.parquet(silver_ev_path)
    except Exception as e:
        print(f"Error reading silver ev data: {e}")
        return

    # Select distinct vehicle attributes
    vehicle_df = silver_df.select("vin_1_10", "ev_type", "cafv_type", "electric_utility").dropDuplicates()

    # Rename columns to match schema
    vehicle_df = vehicle_df.withColumnRenamed("ev_type", "electric_vehicle_type") \
                          .withColumnRenamed("cafv_type", "cafv_eligibility")

    # Generate vehicle_id
    vehicle_df = vehicle_df.withColumn("vehicle_id", md5(col("vin_1_10")))

    dim_path = f"{warehouse_path}/dim_vehicle"

    try:
        existing_dim = spark.read.parquet(dim_path)
        print("Existing dim_vehicle found. Checking for new vehicles.")

        # Find new vehicles
        new_vehicles = vehicle_df.join(
            existing_dim, vehicle_df.vehicle_id == existing_dim.vehicle_id, "leftanti"
        )

        if new_vehicles.count() > 0:
            new_vehicles.write.mode("append").parquet(dim_path)
            print(f"Added {new_vehicles.count()} new vehicles.")
        else:
            print("No new vehicles to add.")

    except Exception as e:
        print("Dim vehicle doesn't exist, doing initial load...")
        vehicle_df.write.mode("overwrite").parquet(dim_path)

if __name__ == "__main__":
    if len(sys.argv) < 3:
        print("Usage: dim_vehicle_loading.py <silver_ev_path> <warehouse_path>")
        sys.exit(1)

    silver_ev = sys.argv[1]
    wh_path = sys.argv[2]

    spark = SparkSession.builder.appName("DimVehicleLoading").getOrCreate()
    load_dim_vehicle(spark, silver_ev, wh_path)
    spark.stop()