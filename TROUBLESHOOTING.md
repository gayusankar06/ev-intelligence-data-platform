# EV Intelligence Data Platform - Execution & Troubleshooting Guide

## 🚀 Quick Start

### 1. Rebuild Docker Images with Updated Requirements
```bash
cd ev-intelligence-data-platform
docker-compose down
docker-compose build --no-cache
docker-compose up -d
```

### 2. Wait for All Services to Initialize
- **Namenode**: ~15 seconds
- **Hive Server**: ~20 seconds  
- **Spark Master**: ~10 seconds
- **Airflow**: ~30 seconds

Monitor logs:
```bash
docker-compose logs -f airflow-webserver
```

### 3. Initialize HDFS Directories
```bash
docker exec namenode hdfs dfs -mkdir -p /data_lake/bronze/ev_population
docker exec namenode hdfs dfs -mkdir -p /data_lake/bronze/youtube_sentiment
docker exec namenode hdfs dfs -mkdir -p /data_lake/silver/ev_population
docker exec namenode hdfs dfs -mkdir -p /data_lake/silver/youtube_sentiment
docker exec namenode hdfs dfs -mkdir -p /data_lake/gold
docker exec namenode hdfs dfs -mkdir -p /data_lake/warehouse
```

### 4. Initialize Hive Metastore
```bash
docker exec hive-server schematool -initSchema -dbType postgres
```

### 5. Create Hive Database & Tables
```bash
docker exec -it hive-server hive -f /warehouse/star_schema.sql
```

### 6. Access Airflow & Trigger DAG
- Open: **http://localhost:8080**
- Login: admin / airflow
- Click on **ev_intelligence_pipeline** DAG
- Click **Trigger DAG** button
- Monitor in **Graph** view

---

## ⚠️ Troubleshooting Common Issues

### Issue 1: Airflow Tasks Showing as Failed (Orange/Red)

**Symptoms**: All DAG tasks are orange/red, not executing

**Root Causes & Solutions**:

#### A. Missing Spark Home Environment
```bash
# Check in airflow container
docker exec airflow-webserver env | grep SPARK

# If missing, add to docker-compose.yml:
environment:
  - SPARK_HOME=/opt/spark
  - JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
```

#### B. Spark Master Not Reachable
```bash
# Test connectivity from Airflow
docker exec airflow-webserver curl -v spark://spark-master:7077

# Verify Spark is running
docker ps | grep spark
```

#### C. Invalid Bash Command Paths
```bash
# Check if Python is in airflow container
docker exec airflow-webserver which python

# Check if spark-submit exists
docker exec airflow-webserver which spark-submit

# If spark-submit not found, update path:
# Replace "spark-submit" with "/opt/spark/bin/spark-submit"
```

#### D. HDFS Namenode Not Ready
```bash
# Check namenode health
docker exec namenode hdfs dfsadmin -report

# Restart if needed
docker restart namenode
sleep 20
# Recreate HDFS directories
```

**Fix**: Edit [airflow/dags/ev_pipeline_dag.py](airflow/dags/ev_pipeline_dag.py) and update BashOperator commands:

```python
load_bronze_ev = BashOperator(
    task_id='load_bronze_ev',
    bash_command='''
    export SPARK_HOME=/opt/spark
    export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
    /opt/spark/bin/spark-submit --master spark://spark-master:7077 \\
        --deploy-mode client \\
        /opt/airflow/pipelines/bronze_pipeline.py \\
        /opt/airflow/data_ingestion/raw/ev_population \\
        hdfs://namenode:9000/data_lake/bronze/ev_population
    '''
)
```

---

### Issue 2: Streamlit Error - ModuleNotFoundError: seaborn

**Solution**: Already fixed in [requirements.txt](requirements.txt)

Run:
```bash
# Reinstall requirements
pip install -r requirements.txt

# Or in Docker:
docker exec airflow-webserver pip install seaborn scikit-learn
```

---

### Issue 3: YouTube API Extract Failing

**Symptoms**: `ModuleNotFoundError: No module named 'googleapiclient'` or sentiment_score not being set

**Causes & Solutions**:

#### A. Missing Google API Python Client
```bash
docker exec airflow-webserver pip install google-api-python-client
```

#### B. Missing YOUTUBE_API_KEY Environment Variable
```bash
# Check if set
docker exec airflow-webserver env | grep YOUTUBE_API_KEY

# If missing, add to docker-compose.yml or .env
YOUTUBE_API_KEY=your_actual_youtube_api_key_here
```

#### C. YouTube Extract Script Issue - Missing search_videos Function
✅ **Already Fixed**: [data_ingestion/youtube_api_extract.py](data_ingestion/youtube_api_extract.py) now has proper `search_videos()` and `calculate_sentiment()` functions.

Verify by running:
```bash
docker exec airflow-webserver python -c "from data_ingestion.youtube_api_extract import search_videos, calculate_sentiment; print('OK')"
```

---

### Issue 4: Bronze Layer Not Loading Data

**Symptoms**: HDFS bronze directories are empty

**Causes**:

#### A. Data Ingestion Task Failing
```bash
# Check airflow logs
docker exec airflow-webserver cat /opt/airflow/logs/dag_id=ev_intelligence_pipeline/task_id=ingest_ev_data/attempt=*/

# Test manually
docker exec airflow-webserver python /opt/airflow/data_ingestion/ev_api_extract.py
```

#### B. Local File Paths Not Accessible
```bash
# Verify directories exist and have data
ls -la /opt/airflow/data_ingestion/raw/ev_population/

# If empty, run extraction first
docker exec airflow-webserver python /opt/airflow/data_ingestion/ev_api_extract.py
```

#### C. Spark Cannot Read JSON
```bash
# Check JSON file format
docker exec airflow-webserver cat /opt/airflow/data_ingestion/raw/ev_population/ev_batch_*.json | head

# Verify it's valid JSON array or newline-delimited JSON
```

**Fix**: Run ingest tasks manually:
```bash
docker exec airflow-webserver python /opt/airflow/data_ingestion/ev_api_extract.py
docker exec airflow-webserver python /opt/airflow/data_ingestion/youtube_api_extract.py
```

---

### Issue 5: Hive Queries Failing in Streamlit

**Symptoms**: `ModuleNotFoundError: No module named 'pyhive'` or connection timeout

**Causes & Solutions**:

#### A. PyHive Not Installed
```bash
pip install 'pyhive[hive]==0.7.0' thrift==0.16.0 sasl==0.3.1 thrift_sasl==0.4.3
```

#### B. Hive Server Not Running
```bash
# Check status
docker ps | grep hive

# Restart
docker restart hive-server
sleep 20
```

#### C. Wrong Host/Port in Connection
```python
# In streamlit_app.py, ensure:
conn = hive.Connection(
    host="hive-server",  # Must match docker-compose service name
    port=10000,          # Default Hive port
    username="hive",
    database="ev_intelligence"
)
```

---

### Issue 6: Dimension Tables Empty After Pipeline

**Symptoms**: Fact table joins fail, 0 rows returned from dashboard

**Causes**:

#### A. Dimension Loading Tasks Failed
```bash
# Check Airflow logs for:
# - load_dim_vehicle
# - load_dim_ev_model
# - load_dim_location
# - load_dim_time

docker logs $(docker ps -q -f "name=airflow")
```

#### B. Silver Data Not Available
```bash
# Verify silver data exists
docker exec namenode hdfs dfs -ls /data_lake/silver/ev_population/

# If empty, check process_silver_ev task logs
```

#### C. HDFS Write Permissions
```bash
# Check permissions
docker exec namenode hdfs dfs -ls -R /data_lake/warehouse/

# Fix if needed
docker exec namenode hdfs dfs -chmod -R 777 /data_lake/warehouse/
```

**Fix**: Manually run dimension loading:
```bash
docker exec spark-master spark-submit --master spark://spark-master:7077 \
  /opt/airflow/warehouse/dim_vehicle_loading.py \
  hdfs://namenode:9000/data_lake/silver/ev_population \
  hdfs://namenode:9000/data_lake/warehouse
```

---

### Issue 7: Python Import Errors in DAG

**Symptoms**: `ImportError` or `ModuleNotFoundError` in Airflow logs

**Solution**:

1. Ensure all Python files have proper `if __name__ == "__main__"` guard
2. Check PYTHONPATH in airflow containers
3. Verify imports at top of files:

```bash
# Test import in airflow
docker exec airflow-webserver python -c "from pipelines.silver_pipeline import *; print('OK')"
docker exec airflow-webserver python -c "from warehouse.dim_loading import *; print('OK')"
```

---

## ✅ Verification Checklist

Run these commands to verify everything is working:

```bash
# 1. Airflow DAG is valid
docker exec airflow-webserver python /opt/airflow/airflow/dags/ev_pipeline_dag.py

# 2. Bronze pipeline can read JSON
docker exec airflow-webserver python /opt/airflow/pipelines/bronze_pipeline.py \
  /opt/airflow/data_ingestion/raw/ev_population \
  hdfs://namenode:9000/data_lake/bronze/ev_population

# 3. Data ingestion produces output
docker exec airflow-webserver python -c "
import os
raw_dir = '/opt/airflow/data_ingestion/raw/ev_population'
files = os.listdir(raw_dir)
print(f'Files in {raw_dir}: {files}')
print(f'Total files: {len(files)}')
"

# 4. Hive can connect
docker exec airflow-webserver python -c "
from pyhive import hive
conn = hive.Connection(host='hive-server', port=10000, username='hive', database='default')
cursor = conn.cursor()
cursor.execute('SHOW TABLES')
print('Hive connection successful')
"

# 5. HDFS is healthy
docker exec namenode hdfs dfsadmin -report

# 6. All required Python modules
docker exec airflow-webserver python -c "
import pyspark, pandas, streamlit, pyhive, seaborn, matplotlib
print('All modules imported successfully')
"
```

---

## 🎯 Expected Output Flow

1. **Airflow Trigger DAG** → 2 ingest tasks run in parallel
2. **Ingest Tasks** → Extract to `/opt/airflow/data_ingestion/raw/`
3. **Bronze Tasks** → Load JSON to HDFS `/data_lake/bronze/`
4. **Silver Tasks** → Clean & partition to HDFS `/data_lake/silver/`
5. **Gold Task** → Aggregate to HDFS `/data_lake/gold/`
6. **Dimension Tasks** → Load dims to HDFS `/data_lake/warehouse/`
7. **Fact Task** → Load fact table to HDFS `/data_lake/warehouse/`
8. **Dashboard Queries** → Join fact + dims in Hive, visualize in Streamlit

---

## 📊 Sample Working Output

If everything works:
```
✓ ingest_ev_data [SUCCESS]
✓ ingest_youtube_data [SUCCESS]
✓ load_bronze_ev [SUCCESS]
✓ load_bronze_youtube [SUCCESS]
✓ process_silver_ev [SUCCESS]
✓ process_silver_youtube [SUCCESS]
✓ process_gold [SUCCESS]
✓ load_dim_location [SUCCESS]
✓ load_dim_vehicle [SUCCESS]
✓ load_dim_ev_model [SUCCESS]
✓ load_dim_time [SUCCESS]
✓ load_fact [SUCCESS]

Dashboard:
✓ Connects to Hive
✓ Shows EV adoption metrics
✓ Displays manufacturer market share
✓ Shows sentiment analysis by make
```

---

## 🆘 Additional Help

If issues persist:

1. Check **all container logs**:
   ```bash
   docker-compose logs --tail=100
   ```

2. Verify **Docker network connectivity**:
   ```bash
   docker exec airflow-webserver ping spark-master
   docker exec airflow-webserver ping namenode
   ```

3. Restart specific services:
   ```bash
   docker restart namenode
   docker restart spark-master
   docker restart hive-server
   docker restart airflow-webserver
   ```

4. Check **requirements.txt** is up to date with all dependencies
