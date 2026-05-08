#!/bin/bash
# QUICK START - Copy and paste these commands in order

echo "=============================================="
echo "EV Intelligence Platform - Quick Start"
echo "=============================================="

# STEP 1: Clean Rebuild
echo ""
echo "[1/6] Stopping and removing containers..."
docker-compose down

echo "[1/6] Building with updated requirements..."
docker-compose build --no-cache

echo "[1/6] Starting all services..."
docker-compose up -d

# STEP 2: Wait for services
echo ""
echo "[2/6] Waiting 30 seconds for services to initialize..."
sleep 30

# STEP 3: Initialize HDFS
echo ""
echo "[3/6] Creating HDFS directories..."
docker exec namenode hdfs dfs -mkdir -p /data_lake/bronze/ev_population
docker exec namenode hdfs dfs -mkdir -p /data_lake/bronze/youtube_sentiment
docker exec namenode hdfs dfs -mkdir -p /data_lake/silver/ev_population
docker exec namenode hdfs dfs -mkdir -p /data_lake/silver/youtube_sentiment
docker exec namenode hdfs dfs -mkdir -p /data_lake/gold
docker exec namenode hdfs dfs -mkdir -p /data_lake/warehouse
echo "✓ HDFS directories created"

# STEP 4: Initialize Hive
echo ""
echo "[4/6] Initializing Hive metastore..."
docker exec hive-server schematool -initSchema -dbType postgres 2>/dev/null
echo "✓ Hive initialized"

# STEP 5: Display Access URLs
echo ""
echo "[5/6] Services Status:"
echo "=============================================="
echo "✓ Airflow:       http://localhost:8080"
echo "  Username: admin"
echo "  Password: airflow"
echo ""
echo "✓ Namenode:      http://localhost:9870"
echo "✓ Spark Master:  http://localhost:8080"
echo "=============================================="

# STEP 6: Ready to trigger
echo ""
echo "[6/6] READY! Next steps:"
echo "=============================================="
echo ""
echo "1. Open Airflow: http://localhost:8080"
echo "2. Login with: admin / airflow"
echo "3. Find DAG: 'ev_intelligence_pipeline'"
echo "4. Click 'Trigger DAG' (blue button)"
echo "5. Wait for all tasks to turn GREEN"
echo "6. Once complete, run dashboard:"
echo "   streamlit run dashboard/streamlit_app.py"
echo ""
echo "=============================================="
echo ""
echo "Monitor pipeline with:"
echo "  docker-compose logs -f airflow-webserver"
echo ""
