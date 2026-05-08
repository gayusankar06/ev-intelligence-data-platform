from pyspark.sql import SparkSession
from pyspark.sql.functions import col, md5, concat_ws
import sys

def load_dim_ev_model(spark, silver_ev_path, warehouse_path):
    """
    Load dim_ev_model from silver EV data.
    """
    print("Loading dim_ev_model...")
    try:
        silver_df = spark.read.parquet(silver_ev_path)
    except Exception as e:
        print(f"Error reading silver ev data: {e}")
        return

    # Select distinct make, model, model_year
    model_df = silver_df.select("make", "model", "model_year").dropDuplicates()

    # Generate model_id
    model_df = model_df.withColumn("model_id", md5(concat_ws("||", col("make"), col("model"), col("model_year"))))

    dim_path = f"{warehouse_path}/dim_ev_model"

    try:
        existing_dim = spark.read.parquet(dim_path)
        print("Existing dim_ev_model found. Checking for new models.")

        # Find new models
        new_models = model_df.join(
            existing_dim, model_df.model_id == existing_dim.model_id, "leftanti"
        )

        if new_models.count() > 0:
            new_models.write.mode("append").parquet(dim_path)
            print(f"Added {new_models.count()} new models.")
        else:
            print("No new models to add.")

    except Exception as e:
        print("Dim ev_model doesn't exist, doing initial load...")
        model_df.write.mode("overwrite").parquet(dim_path)

if __name__ == "__main__":
    if len(sys.argv) < 3:
        print("Usage: dim_ev_model.py <silver_ev_path> <warehouse_path>")
        sys.exit(1)

    silver_ev = sys.argv[1]
    wh_path = sys.argv[2]

    spark = SparkSession.builder.appName("DimEvModelLoading").getOrCreate()
    load_dim_ev_model(spark, silver_ev, wh_path)
    spark.stop()