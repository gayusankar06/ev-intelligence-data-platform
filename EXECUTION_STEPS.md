# Step-by-step execution commands for EV Intelligence Pipeline

## 1. CLEAN REBUILD - Run this if you want a fresh start
```bash
cd ev-intelligence-data-platform
docker-compose down -v
docker-compose build --no-cache
docker-compose up -d
```

## 2. WAIT FOR SERVICES - Wait 30-45 seconds for all services to start

## 3. INITIALIZE HDFS
```bash
# Create HDFS directories
docker exec namenode hdfs dfs -mkdir -p /data_lake/bronze/ev_population
docker exec namenode hdfs dfs -mkdir -p /data_lake/bronze/youtube_sentiment
docker exec namenode hdfs dfs -mkdir -p /data_lake/silver/ev_population
docker exec namenode hdfs dfs -mkdir -p /data_lake/silver/youtube_sentiment
docker exec namenode hdfs dfs -mkdir -p /data_lake/gold
docker exec namenode hdfs dfs -mkdir -p /data_lake/warehouse
```

## 4. INITIALIZE HIVE
```bash
# Initialize metastore
docker exec hive-server schematool -initSchema -dbType postgres

# Create database and tables
docker exec -it hive-server hive <<EOF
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

MSCK REPAIR TABLE fact_ev_adoption;
EOF
```

## 5. ACCESS AIRFLOW UI
```
Open in browser: http://localhost:8080
Login: admin / airflow
```

## 6. TRIGGER PIPELINE IN AIRFLOW
- Go to DAGs page
- Find: **ev_intelligence_pipeline**
- Click on it
- Click **Trigger DAG** (blue button)
- Go to **Graph** view to monitor
- Wait for all tasks to complete (should show green checkmarks)

## 7. MONITOR PROGRESS
```bash
# Watch airflow logs in real-time
docker compose logs -f airflow-webserver

# Check HDFS for populated directories
docker exec namenode hdfs dfs -ls -R /data_lake/

# Check Hive for loaded tables
docker exec hive-server hive -e "SELECT COUNT(*) FROM ev_intelligence.fact_ev_adoption;"
```

## 8. RUN STREAMLIT DASHBOARD (after pipeline completes)
```bash
# Option 1: Local machine
streamlit run dashboard/streamlit_app.py

# Option 2: In Docker
docker exec -it airflow-webserver streamlit run /opt/airflow/dashboard/streamlit_app.py
```

## 9. VERIFY SUCCESS
Dashboard should show:
- ✓ Total EV Registrations metric
- ✓ Average Electric Range
- ✓ Manufacturer Market Share chart
- ✓ EV Adoption by State chart
- ✓ Sentiment Analysis charts

---

## QUICK FIXES FOR COMMON ERRORS

### If Airflow tasks fail (red/orange):
1. Check logs: `docker compose logs airflow-webserver`
2. Verify HDFS is running: `docker exec namenode hdfs dfs -ls /`
3. Check Spark is reachable: `docker exec airflow-webserver ping spark-master`
4. Restart Airflow: `docker restart airflow-webserver && sleep 10`

### If Streamlit shows "seaborn not found":
```bash
docker exec airflow-webserver pip install seaborn scikit-learn
```

### If Hive connection fails:
```bash
# Restart Hive
docker restart hive-server
sleep 20
# Verify connection
docker exec airflow-webserver python -c "from pyhive import hive; print('pyhive OK')"
```

### If HDFS is empty after pipeline:
```bash
# Manually run ingest
docker exec airflow-webserver python /opt/airflow/data_ingestion/ev_api_extract.py

# Manually run bronze load
docker exec spark-master spark-submit --master spark://spark-master:7077 \
  /opt/airflow/pipelines/bronze_pipeline.py \
  /opt/airflow/data_ingestion/raw/ev_population \
  hdfs://namenode:9000/data_lake/bronze/ev_population
```

---

## ALL SERVICES STATUS
```bash
# Check all containers running
docker compose ps

# Expected output (all should be "Up"):
NAME                      STATUS
airflow-webserver         Up (healthy)
airflow-scheduler         Up
spark-master              Up
spark-worker              Up
namenode                  Up (healthy)
datanode                  Up
hive-server               Up
```
