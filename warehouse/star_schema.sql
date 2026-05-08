-- Hive Star Schema Design for EV Data Platform

CREATE DATABASE IF NOT EXISTS ev_intelligence;
USE ev_intelligence;

-- Dimension Tables
CREATE EXTERNAL TABLE IF NOT EXISTS dim_location (
    location_id STRING,
    state STRING,
    county STRING,
    city STRING,
    postal_code STRING,
    legislative_district STRING,
    -- SCD Type 2 fields
    effective_start_date TIMESTAMP,
    effective_end_date TIMESTAMP,
    is_current BOOLEAN
)
STORED AS PARQUET
LOCATION '/data_lake/warehouse/dim_location';

CREATE EXTERNAL TABLE IF NOT EXISTS dim_vehicle (
    vehicle_id STRING,
    vin_1_10 STRING,
    electric_vehicle_type STRING,
    cafv_eligibility STRING,
    electric_utility STRING,
    -- SCD Type 2 fields
    effective_start_date TIMESTAMP,
    effective_end_date TIMESTAMP,
    is_current BOOLEAN
)
STORED AS PARQUET
LOCATION '/data_lake/warehouse/dim_vehicle';

CREATE EXTERNAL TABLE IF NOT EXISTS dim_ev_model (
    model_id STRING,
    make STRING,
    model STRING,
    model_year INT
)
STORED AS PARQUET
LOCATION '/data_lake/warehouse/dim_ev_model';

CREATE EXTERNAL TABLE IF NOT EXISTS dim_time (
    time_id INT,
    year INT,
    month INT,
    day INT,
    date_iso STRING
)
STORED AS PARQUET
LOCATION '/data_lake/warehouse/dim_time';


-- Fact Table
CREATE EXTERNAL TABLE IF NOT EXISTS fact_ev_adoption (
    fact_id STRING,
    location_id STRING,
    vehicle_id STRING,
    model_id STRING,
    time_id INT,
    electric_range INT,
    sentiment_score DOUBLE,
    base_msrp DOUBLE
)
PARTITIONED BY (registration_year INT, registration_state STRING)
STORED AS PARQUET
LOCATION '/data_lake/warehouse/fact_ev_adoption';

-- Note: In Hive, when pointing to partitioned external tables, run:
-- MSCK REPAIR TABLE fact_ev_adoption;
