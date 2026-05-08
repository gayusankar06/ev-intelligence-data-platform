from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

# Default arguments for the DAG
default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
with DAG(
    'ev_intelligence_pipeline',
    default_args=default_args,
    description='Batch Pipeline for EV Adoption & Sentiment Platform',
    schedule_interval='@daily',
    catchup=False
) as dag:

    # 1. Ingestion Layer
    ingest_ev_data = BashOperator(
        task_id='ingest_ev_data',
        bash_command='cd /opt/airflow && python data_ingestion/ev_api_extract.py'
    )
    
    ingest_youtube_data = BashOperator(
        task_id='ingest_youtube_data',
        bash_command='cd /opt/airflow && python data_ingestion/youtube_api_extract.py'
    )

    # 2. Bronze Load
    load_bronze_ev = BashOperator(
        task_id='load_bronze_ev',
        bash_command='''spark-submit --master spark://spark-master:7077 \
            --deploy-mode client \
            /opt/airflow/pipelines/bronze_pipeline.py \
            /opt/airflow/data_ingestion/raw/ev_population \
            hdfs://namenode:9000/data_lake/bronze/ev_population'''
    )
    
    load_bronze_yt = BashOperator(
        task_id='load_bronze_youtube',
        bash_command='''spark-submit --master spark://spark-master:7077 \
            --deploy-mode client \
            /opt/airflow/pipelines/bronze_pipeline.py \
            /opt/airflow/data_ingestion/raw/youtube_sentiment \
            hdfs://namenode:9000/data_lake/bronze/youtube_sentiment'''
    )

    # 3. Silver Layer (Cleaning & Quality Checks)
    process_silver_ev = BashOperator(
        task_id='process_silver_ev',
        bash_command='''spark-submit --master spark://spark-master:7077 \
            --deploy-mode client \
            /opt/airflow/pipelines/silver_pipeline.py \
            ev \
            hdfs://namenode:9000/data_lake/bronze/ev_population \
            hdfs://namenode:9000/data_lake/silver/ev_population'''
    )
    
    process_silver_yt = BashOperator(
        task_id='process_silver_youtube',
        bash_command='''spark-submit --master spark://spark-master:7077 \
            --deploy-mode client \
            /opt/airflow/pipelines/silver_pipeline.py \
            youtube \
            hdfs://namenode:9000/data_lake/bronze/youtube_sentiment \
            hdfs://namenode:9000/data_lake/silver/youtube_sentiment'''
    )

    # 4. Gold Layer (Aggregation)
    process_gold = BashOperator(
        task_id='process_gold',
        bash_command='''spark-submit --master spark://spark-master:7077 \
            --deploy-mode client \
            /opt/airflow/pipelines/gold_pipeline.py \
            hdfs://namenode:9000/data_lake/silver/ev_population \
            hdfs://namenode:9000/data_lake/silver/youtube_sentiment \
            hdfs://namenode:9000/data_lake/gold'''
    )

    # 5. Data Warehouse (Dimensions & Fact)
    load_dim_location = BashOperator(
        task_id='load_dim_location',
        bash_command='''spark-submit --master spark://spark-master:7077 \
            --deploy-mode client \
            /opt/airflow/warehouse/dim_loading.py \
            hdfs://namenode:9000/data_lake/silver/ev_population \
            hdfs://namenode:9000/data_lake/warehouse'''
    )
    
    load_dim_vehicle = BashOperator(
        task_id='load_dim_vehicle',
        bash_command='''spark-submit --master spark://spark-master:7077 \
            --deploy-mode client \
            /opt/airflow/warehouse/dim_vehicle_loading.py \
            hdfs://namenode:9000/data_lake/silver/ev_population \
            hdfs://namenode:9000/data_lake/warehouse'''
    )
    
    load_dim_ev_model = BashOperator(
        task_id='load_dim_ev_model',
        bash_command='''spark-submit --master spark://spark-master:7077 \
            --deploy-mode client \
            /opt/airflow/warehouse/dim_ev_model_loading.py \
            hdfs://namenode:9000/data_lake/silver/ev_population \
            hdfs://namenode:9000/data_lake/warehouse'''
    )
    
    load_dim_time = BashOperator(
        task_id='load_dim_time',
        bash_command='''spark-submit --master spark://spark-master:7077 \
            --deploy-mode client \
            /opt/airflow/warehouse/dim_time_loading.py \
            hdfs://namenode:9000/data_lake/warehouse'''
    )
    
    load_fact = BashOperator(
        task_id='load_fact',
        bash_command='''spark-submit --master spark://spark-master:7077 \
            --deploy-mode client \
            /opt/airflow/warehouse/fact_loading.py \
            hdfs://namenode:9000/data_lake/silver/ev_population \
            hdfs://namenode:9000/data_lake/gold/ev_public_sentiment_summary \
            hdfs://namenode:9000/data_lake/warehouse'''
    )

    # Dependencies
    ingest_ev_data >> load_bronze_ev >> process_silver_ev
    ingest_youtube_data >> load_bronze_yt >> process_silver_yt
    
    [process_silver_ev, process_silver_yt] >> process_gold
    process_silver_ev >> [load_dim_location, load_dim_vehicle, load_dim_ev_model, load_dim_time] >> load_fact
    process_gold >> load_fact

