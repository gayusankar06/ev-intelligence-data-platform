# Running and Testing the EV Intelligence Platform

This document outlines the steps to run the complete Hadoop, Hive, Spark, and Airflow stack via Docker, how to test the data pipelines, and how to safely modify the code.

## 1. Prerequisites 
Before running the project, ensure your environment meets these requirements:
* **Docker Desktop** installed and running on Windows.
* **System Resources**: In your Docker Desktop Settings -> Resources, allocate at least **8GB RAM** (12GB+ recommended) and **4 CPU cores**. Running big data clusters is highly resource-intensive. 

## 2. Starting the Environment
Open a terminal (PowerShell or Git Bash) and navigate to the project directory:

```bash
cd D:\DE\ev-intelligence-data-platform
```

Then, execute the `docker-compose` build and up sequence:
```bash
# Build the custom Spark and Airflow images
docker-compose build

# Boot up the massive data cluster in the background
docker-compose up -d
```

### Checking Service Health
You can run `docker ps` to see if your containers are healthy.
Important interfaces to monitor:
1. **HDFS Namenode**: `http://localhost:9870`
2. **Spark Master UI**: `http://localhost:8080`
3. **Airflow Web UI**: `http://localhost:8081` (Login is `admin` / `admin`)
4. **Streamlit Dashboard**: `http://localhost:8501`

*(Note: Airflow may take 3-5 minutes to initialize its database. Streamlit may not show data until the Hive tables are loaded via Airflow.)*

---

## 3. How to Test the Data Pipeline via Airflow

The standard way to trigger your ETL pipeline is through Apache Airflow:

1. Open a browser and go to `http://localhost:8081`. 
2. Sign in with username: `admin` and password: `admin`.
3. You will see a DAG named `ev_intelligence_pipeline`.
4. **Unpause the DAG**: Toggle the switch on the left side of the DAG name to turn it from paused to active.
5. **Trigger DAG**: Click the "Play" button (▶) on the right side under the "Actions" tab, and select **Trigger DAG**.
6. Click the DAG name to open the Grid/Graph view. You will see the tasks light up in dark green as they run sequentially:
   - `ingest_ev_data` & `ingest_youtube_data`
   - `load_bronze_ev` & `load_bronze_youtube`
   - `process_silver_ev` & `process_silver_youtube`
   - `process_gold`
   - `load_dimensions` -> `load_fact`

### Manual Verification of HDFS (Optional)
If you want to manually verify files are landing in your Medallion architecture:
```bash
# Exec into your Hadoop Namenode
docker exec -it namenode bash

# List your Bronze files
hdfs dfs -ls /data_lake/bronze/ev_population

# Check the Hive Data Warehouse directory
hdfs dfs -ls /data_lake/warehouse/fact_ev_adoption
```

---

## 4. How to Make Changes to the Codebase

The architecture uses Docker volume mapping. This means that if you change the Python and Spark scripts in your host Windows machine (`D:\DE\ev-intelligence-data-platform`), **the changes reflect automatically inside the Docker containers!** You do not need to rebuild the Docker images.

### Modifying Data Transformations 
If you want to change what columns are extracted or how data is cleaned:
* Change logic inside `spark_jobs/cleaning_jobs.py` or `spark_jobs/aggregation_jobs.py`.
* Change logic inside `data_quality/validation_checks.py`.

*How to Test Changes*: Re-run the DAG in Airflow! Since Spark is configured for `PartitionOverwrite` mode, you can safely rerun jobs without data duplication.

### Modifying Hive SQL Queries or Dashboards
* Modify queries inside `analytics/ev_queries.sql` or `warehouse/star_schema.sql`.
* Modify the dashboard user-interface inside `dashboard/streamlit_app.py`. 

*How to Test Changes*: Just hit "Refresh" in your browser at `http://localhost:8501`. Streamlit detects file changes on your local system instantly.

### Adding New Python Packages (Requires Re-build)
If you add a new data science library (like `scipy` or `nltk`) to `requirements.txt`:
You **must** rebuild the image.
```bash
# Stop current cluster
docker-compose down

# Rebuild images with new requirements
docker-compose build

# Spin up again
docker-compose up -d
```
