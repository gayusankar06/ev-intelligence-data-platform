import os
import json
import time
import logging
from datetime import datetime, timezone, timedelta
import yaml
from googleapiclient.discovery import build
import googleapiclient.errors
from dotenv import load_dotenv
import uuid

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
                    return func(*args, **kwargs)
                except googleapiclient.errors.HttpError as e:
                    # --- 3. Error Handling ---
                    error_reason = json.loads(e.content)['error']['errors'][0]['reason']
                    if error_reason in ['quotaExceeded', 'rateLimitExceeded']:
                        backoff_time = 2 ** retries
                        logger.warning(f"Rate limited. Retrying in {backoff_time}s... (Attempt {retries + 1}/{max_retries})")
                        time.sleep(backoff_time)
                        retries += 1
                    elif error_reason == 'commentsDisabled':
                        logger.info("Comments disabled for this video, skipping.")
                        return None
                    else:
                        logger.error(f"HTTP Error: {e.resp.status} - {error_reason}")
                        raise e
            logger.critical("Max retries exceeded.")
            raise Exception("Max retries exceeded due to rate limits.")
        return wrapper
    return decorator

def get_last_extraction_time(checkpoint_file):
    # --- 7. Incremental Data Ingestion ---
    try:
        with open(checkpoint_file, 'r') as f:
            data = json.load(f)
            return data.get('last_extraction_timestamp')
    except (FileNotFoundError, json.JSONDecodeError):
        # Default to 30 days ago if no checkpoint
        default_time = datetime.now(timezone.utc) - timedelta(days=30)
        return default_time.isoformat()

def update_checkpoint(checkpoint_file, timestamp):
    os.makedirs(os.path.dirname(checkpoint_file), exist_ok=True)
    with open(checkpoint_file, 'w') as f:
        json.dump({'last_extraction_timestamp': timestamp}, f)

@exponential_backoff_retry(max_retries=5)
def search_videos(youtube, query, published_after, page_token=None, limit=50):
    request = youtube.search().list(
        part="snippet",
        q=query,
        type="video",
        publishedAfter=published_after,
        maxResults=limit,
        pageToken=page_token
    )
    return request.execute()

@exponential_backoff_retry(max_retries=5)
def get_video_comments(youtube, video_id):
    try:
        request = youtube.commentThreads().list(
            part="snippet",
            videoId=video_id,
            maxResults=10  # Limit to avoid quota
        )
        response = request.execute()
        comments = []
        for item in response.get('items', []):
            comment = item['snippet']['topLevelComment']['snippet']['textDisplay']
            comments.append(comment)
        return comments
    except Exception as e:
        logger.warning(f"Could not get comments for video {video_id}: {e}")
        return []

def calculate_sentiment(comments):
    if not comments:
        return 3.0  # Neutral
    # Simple sentiment: count positive/negative words
    positive_words = ['good', 'great', 'best', 'love', 'excellent', 'amazing', 'awesome', 'perfect', 'like', 'recommend']
    negative_words = ['bad', 'worst', 'hate', 'terrible', 'awful', 'disappoint', 'poor', 'suck', 'dislike', 'avoid']
    score = 0
    for comment in comments:
        text = comment.lower()
        pos = sum(1 for word in positive_words if word in text)
        neg = sum(1 for word in negative_words if word in text)
        score += pos - neg
    if len(comments) == 0:
        return 3.0
    avg_score = score / len(comments)
    # Scale to 1-5
    return max(1.0, min(5.0, 3.0 + avg_score))

def extract_youtube_data():
    # --- 1. Security Best Practices ---
    api_key = os.getenv("YOUTUBE_API_KEY")
    if not api_key:
        logger.critical("YOUTUBE_API_KEY is not set.")
        raise ValueError("API Key missing.")

    # --- 2. Configuration Driven Pipeline ---
    config = load_config()['youtube']
    queries = config['keywords']
    max_results = config['max_results_per_page']
    batch_size = config['batch_write_size']
    checkpoint_file = config['checkpoint_file']
    
    youtube = build("youtube", "v3", developerKey=api_key)
    published_after = get_last_extraction_time(checkpoint_file)
    
    logger.info(f"Starting extract for videos published after {published_after}")
    
    # --- 8. Ingestion Metadata ---
    batch_id = f"yt_batch_{datetime.now().strftime('%Y%m%d%H%M%S')}"
    run_timestamp = datetime.now(timezone.utc).isoformat()
    
    # --- 6. Large Data Strategy (Chunk by Keywords) ---
    all_records = []
    output_dir = "/opt/airflow/data_ingestion/raw/youtube_sentiment"
    os.makedirs(output_dir, exist_ok=True)
    
    for query in queries:
        logger.info(f"Extracting keyword: {query}")
        page_token = None
        
        while True:
            # --- 5. Pagination Handling ---
            logger.info("Fetching a page of search results...")
            response = search_videos(youtube, query, published_after, page_token, max_results)
            if not response:
                break
                
            items = response.get('items', [])
            
            for item in items:
                video_id = item['id']['videoId']
                # Get comments
                comments = get_video_comments(youtube, video_id)
                sentiment_score = calculate_sentiment(comments)
                comment_text = ' | '.join(comments[:5]) if comments else 'No comments'
                
                # Basic parsing
                record = {
                    "video_id": video_id,
                    "title": item['snippet']['title'],
                    "description": item['snippet']['description'],
                    "published_at": item['snippet']['publishedAt'],
                    "category": "Autos & Vehicles", # Simplification as category requires another API call
                    # --- 8. Audit Fields ---
                    "ingestion_timestamp": run_timestamp,
                    "source_system": "youtube_api",
                    "api_endpoint": "search.list",
                    "extraction_batch_id": batch_id,
                    "sentiment_score": sentiment_score,
                    "comment_text": comment_text,
                    "comment_id": str(uuid.uuid4())
                }
                
                # --- 11. Data Quality Validation ---
                if record["video_id"]:
                    all_records.append(record)
            
            # --- 16. Memory Efficiency (Batching) ---
            if len(all_records) >= batch_size:
                file_path = os.path.join(output_dir, f"{batch_id}_{int(time.time())}.json")
                with open(file_path, "w") as f:
                    json.dump(all_records, f)
                logger.info(f"Flushed {len(all_records)} records to {file_path}")
                all_records.clear()
            
            page_token = response.get('nextPageToken')
            if not page_token:
                break

    # Flush remaining
    if len(all_records) > 0:
        file_path = os.path.join(output_dir, f"{batch_id}_{int(time.time())}.json")
        with open(file_path, "w") as f:
            json.dump(all_records, f)
        logger.info(f"Flushed final {len(all_records)} records to {file_path}")

    # Update Checkpoint
    update_checkpoint(checkpoint_file, run_timestamp)
    logger.info("YouTube Extraction Completed successfully.")

if __name__ == "__main__":
    extract_youtube_data()
