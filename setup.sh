#!/bin/bash
# Comprehensive setup and troubleshooting guide for EV Intelligence Data Platform

echo "=========================================="
echo "EV Intelligence Data Platform - Setup Guide"
echo "=========================================="

# Step 1: Ensure requirements are updated in Docker
echo ""
echo "[Step 1] Rebuilding Docker images with updated requirements..."
docker-compose down
docker-compose build --no-cache

echo ""
echo "[Step 2] Starting all services..."
docker-compose up -d

echo ""
echo "[Step 3] Waiting for services to initialize (30 seconds)..."
sleep 30

# Check service health
echo ""
echo "[Step 4] Checking service status..."
echo "Checking Namenode..."
curl -s http://localhost:9870 > /dev/null && echo "✓ Namenode is running" || echo "✗ Namenode failed"

echo "Checking Hive Server..."
nc -zv localhost 10000 2>&1 | grep -q "succeeded" && echo "✓ Hive is running" || echo "✗ Hive not ready yet"

echo "Checking Spark Master..."
curl -s http://localhost:8080 > /dev/null && echo "✓ Spark Master is running" || echo "✗ Spark Master failed"

echo "Checking Airflow..."
curl -s http://localhost:8080 > /dev/null && echo "✓ Airflow is running" || echo "✗ Airflow failed"

echo ""
echo "[Step 5] Creating HDFS directories..."
docker exec namenode hdfs dfs -mkdir -p /data_lake/bronze/ev_population
docker exec namenode hdfs dfs -mkdir -p /data_lake/bronze/youtube_sentiment
docker exec namenode hdfs dfs -mkdir -p /data_lake/silver/ev_population
docker exec namenode hdfs dfs -mkdir -p /data_lake/silver/youtube_sentiment
docker exec namenode hdfs dfs -mkdir -p /data_lake/gold
docker exec namenode hdfs dfs -mkdir -p /data_lake/warehouse

echo ""
echo "[Step 6] Initializing Hive metastore..."
docker exec hive-server schematool -initSchema -dbType postgres

echo ""
echo "=========================================="
echo "Setup Complete!"
echo "=========================================="
echo ""
echo "Access Points:"
echo "  - Airflow UI: http://localhost:8080"
echo "  - Namenode: http://localhost:9870"
echo "  - Spark Master: http://localhost:8080"
echo ""
echo "Next Steps:"
echo "  1. Access Airflow: http://localhost:8080"
echo "  2. Create connections for Spark (if needed)"
echo "  3. Trigger the ev_intelligence_pipeline DAG"
echo "  4. Monitor execution in DAG Graph view"
echo "  5. Once complete, run: streamlit run dashboard/streamlit_app.py"
echo ""
