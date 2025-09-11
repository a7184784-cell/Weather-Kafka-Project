import os
from dotenv import load_dotenv

load_dotenv()

# Kafka
BROKER_ADDRESS = "localhost:9092"
TOPIC_NAME = "fx_rates"

# API
API_KEY = os.getenv("API_TOKEN")  

# PostgreSQL
DB_CONFIG = {
    "dbname": os.getenv("DB_NAME", "fxdb"),
    "user": os.getenv("DB_USER", "fx_user"),
    "password": os.getenv("DB_PASS", "fx_pass"),
    "host": os.getenv("DB_HOST", "localhost"),
    "port": os.getenv("DB_PORT", "5432")
}
