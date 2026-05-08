import os
import json
import time
import logging
from datetime import datetime, timezone, timedelta
import yaml
import requests
from dotenv import load_dotenv

# --- 9. Logging (Production Level) ---
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler()]
)
logger = logging.getLogger(__name__)

# Load Environment Variables (.env)
load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '.env'))

def load_config():
    config_path = os.path.join(os.path.dirname(__file__), 'config.yaml')
    with open(config_path, 'r') as f:
        return yaml.safe_load(f)

# --- 4. Rate Limit Handling (Auto Throttling) ---
def exponential_backoff_retry(max_retries=5):
    def decorator(func):
        def wrapper(*args, **kwargs):
            retries = 0
            while retries < max_retries:
                try:
                    response = func(*args, **kwargs)
                    response.raise_for_status()
                    return response
                except requests.exceptions.RequestException as e:
                    # Handle 429 Too Many Requests or 500s
                    if response is not None and response.status_code in [429, 500, 502, 503, 504]:
                        backoff_time = 2 ** retries
                        logger.warning(f"HTTP {response.status_code}. Retrying in {backoff_time}s... (Attempt {retries + 1}/{max_retries})")
                        time.sleep(backoff_time)
                        retries += 1
                    else:
                        logger.error(f"HTTP Error occurred: {e}")
                        raise e
            logger.critical("Max retries exceeded.")
            raise Exception("Max retries exceeded due to rate limits or server errors.")
        return wrapper
    return decorator

def get_last_extraction_time(checkpoint_file):
    try:
        with open(checkpoint_file, 'r') as f:
            data = json.load(f)
            return data.get('last_extraction_timestamp')
    except (FileNotFoundError, json.JSONDecodeError):
        # Default to old date if no checkpoint
        return "2000-01-01T00:00:00"

def update_checkpoint(checkpoint_file, timestamp):
    os.makedirs(os.path.dirname(checkpoint_file), exist_ok=True)
    with open(checkpoint_file, 'w') as f:
        json.dump({'last_extraction_timestamp': timestamp}, f)

@exponential_backoff_retry(max_retries=5)
def fetch_ev_page(endpoint, headers, limit, offset, last_extraction_time):
    # Socrata API permits filtering by a pseudo timestamp typically. 
    # Because Socrata doesn't have a guaranteed `updated_at` column in all datasets, 
    # we simulate incremental loading by fetching all or applying a where clause if available.
    # In this exact dataset, we will just use offset/limit for full sync.
    params = {
        "$limit": limit,
        "$offset": offset,
        "$order": "vin_1_10" # Order to ensure stable pagination
    }
    return requests.get(endpoint, headers=headers, params=params)

def extract_ev_data():
    # --- 1. Security Best Practices ---
    api_token = os.getenv("SOCRATA_APP_TOKEN")
    
    # --- 2. Configuration Driven Pipeline ---
    config = load_config()['ev_population']
    endpoint = config['endpoint']
    limit = config['pagination_limit']
    batch_size = config['batch_write_size']
    checkpoint_file = config['checkpoint_file']
    
    headers = {}
    if api_token and not api_token.startswith("http"):
        # Socrata uses X-App-Token
        headers['X-App-Token'] = api_token
        
    last_extraction_time = get_last_extraction_time(checkpoint_file)
    logger.info(f"Starting extract for EV. Last Checkpoint: {last_extraction_time}")
    
    # --- 8. Ingestion Metadata ---
    batch_id = f"ev_batch_{datetime.now().strftime('%Y%m%d%H%M%S')}"
    run_timestamp = datetime.now(timezone.utc).isoformat()
    
    output_dir = "/opt/airflow/data_ingestion/raw/ev_population"
    os.makedirs(output_dir, exist_ok=True)
    
    offset = 0
    all_records = []
    
    while True:
        logger.info(f"Fetching records offset {offset}...")
        response = fetch_ev_page(endpoint, headers, limit, offset, last_extraction_time)
        data = response.json()
        
        if not data:
            logger.info("No more records returned.")
            break
            
        for item in data:
            # Audit columns
            item['ingestion_timestamp'] = run_timestamp
            item['source_system'] = 'socrata_api'
            item['api_endpoint'] = endpoint
            item['extraction_batch_id'] = batch_id
            all_records.append(item)
            
        # Memory Efficiency / Chucking
        if len(all_records) >= batch_size:
            file_path = os.path.join(output_dir, f"{batch_id}_{offset}.json")
            with open(file_path, "w") as f:
                json.dump(all_records, f)
            logger.info(f"Flushed {len(all_records)} records to {file_path}")
            all_records.clear()
            
        if len(data) < limit:
            # Reached the last page
            break
            
        offset += limit
        
    # Flush remaining
    if len(all_records) > 0:
        file_path = os.path.join(output_dir, f"{batch_id}_final_{offset}.json")
        with open(file_path, "w") as f:
            json.dump(all_records, f)
        logger.info(f"Flushed final {len(all_records)} records to {file_path}")
        
    update_checkpoint(checkpoint_file, run_timestamp)
    logger.info("EV Extraction Completed successfully.")

if __name__ == "__main__":
    extract_ev_data()
