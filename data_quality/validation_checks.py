from pyspark.sql import DataFrame
from pyspark.sql.functions import col, isnull
import sys

class DataQualityException(Exception):
    pass

def check_nulls(df: DataFrame, columns: list) -> bool:
    """
    Checks if there are any null values in the specified columns.
    Raises exception if nulls are found to fail the pipeline.
    """
    for c in columns:
        null_count = df.filter(col(c).isNull()).count()
        if null_count > 0:
            print(f"FAILED: Column {c} contains {null_count} nulls.")
            raise DataQualityException(f"Data Quality Check Failed: Nulls in {c}")
    return True

def validate_electric_range(df: DataFrame, range_column="electric_range") -> bool:
    """
    Validates that the electric range is >= 0 for applicable cars.
    Note: Some fields may not have electric_range. We just ensure it's not negative if present.
    """
    if range_column in df.columns:
        invalid_count = df.filter(col(range_column) < 0).count()
        if invalid_count > 0:
            print(f"FAILED: Column {range_column} contains {invalid_count} negative values.")
            raise DataQualityException(f"Data Quality Check Failed: Negative {range_column}")
    return True

def remove_duplicates(df: DataFrame, primary_keys: list = None) -> DataFrame:
    """
    Removes fully duplicated rows, or duplicates based on a subset of columns.
    """
    if primary_keys:
        return df.dropDuplicates(subset=primary_keys)
    return df.dropDuplicates()

def run_ev_silver_checks(df: DataFrame) -> bool:
    """
    Runs all data quality checks for the EV population silver layer.
    """
    # Important columns that shouldn't be null
    essential_cols = ["vin_1_10", "county", "city", "state", "electric_vehicle_type"]
    
    # Clean column names logic happens in pipeline, we check here
    clean_cols = [c.replace(" ", "_").lower() for c in essential_cols]
    
    # We only check columns that exist in the payload
    cols_to_check = [c for c in clean_cols if c in df.columns]
    
    check_nulls(df, cols_to_check)
    validate_electric_range(df, "electric_range")
    
    print("All Data Quality Checks Passed!")
    return True
