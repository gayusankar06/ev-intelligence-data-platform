# Electric Vehicle & Public Sentiment Intelligence Platform
## Architecture Documentation

### 1. Architecture Diagram
```mermaid
graph TD
    subgraph External Sources
      API[Data.gov EV Population API]
      YT[YouTube Data API / Mock]
    end

    subgraph Orchestration
      AF[Apache Airflow]
    end

    subgraph Data Lake HDFS
      BR[Bronze Layer]
      SL[Silver Layer]
      GL[Gold Layer]
    end

    subgraph Processing Engine
      SP[PySpark Cluster]
      DQ[Data Quality Validator]
    end

    subgraph Data Warehouse
      HV[Apache Hive]
      FM[Fact & Dimensions]
    end

    subgraph Analytics
      ST[Streamlit Dashboard]
    end

    API -->|Python Ingest| AF
    YT -->|Python Ingest| AF
    AF -->|JSON Storage| BR
    BR -.->|Read| SP
    SP -->|Evaluate| DQ
    DQ -->|Pass| SP
    SP -->|Parquet Write| SL
    SL -.->|Aggregate| SP
    SP -->|Write| GL
    GL -->|External Tables| HV
    HV -->|PyHive Query| ST
```

### 2. Data Flow Explanation
1. **Ingestion**: Daily cron/Airflow schedules hit the EV data API and YouTube API. The raw JSON output is staged in the `/data_lake/bronze/` HDFS layer. Mode is append-only.
2. **Silver Processing**: Spark jobs read the bronze data, drop duplicates, standardize column names, cast types, and append `ingestion_timestamp`. Data quality checks ensure numeric fields aren't negative and critical locations aren't null. Resulting data is written as Parquet, partitioned by `year`, `month`, and `state`.
3. **Gold Aggregation**: Aggregation jobs read from Silver to build pre-summarized data models representing sentiment vs maker trends, region distribution, etc., dumping to `/data_lake/gold/`.
4. **Data Warehouse**: Slowly Changing Dimension Type 2 processes run against `dim_location` and `dim_vehicle`. Then, `fact_ev_adoption` is loaded through joining dimension business keys. Data sits in Hive External tables pointing to the Gold/Warehouse HDFS directories.
5. **Analytics**: Streamlit retrieves data using `PyHive` communicating with the `hive-server` thrift endpoint to serve an interactive front-end.

### 3. Pipeline Dependencies
In Airflow, the execution follows a strict topological sort:
* `ingest_ev_data` and `ingest_youtube_data` execute concurrently.
* Once local files are down, `load_bronze_ev` and `load_bronze_yt` upload them to HDFS.
* Silver processes `process_silver_ev` requires Bronze EV success.
* Gold aggregation requires both Silver jobs.
* Warehouse dimension loading (`load_dimensions`) maps to Silver EV. Fact loading (`load_fact`) requires both dimension loading & gold sentiment summaries.

### 4. Performance Optimization
- **Partitioning**: The Silver EV datasets and Hive Fact tables are partitioned by `registration_year` and `registration_state`. Querying adoption by state drastically prunes data, resulting in faster IO reads.
- **Parquet**: Used for Silver and Gold, providing columnar predicate pushdown and compression.
- **SCD Type 2**: Instead of reloading millions of dimension records, `dim_loading.py` isolates only new records via a Left-Anti join against md5 hashes, drastically reducing network shuffling.
