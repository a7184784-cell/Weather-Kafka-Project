import os
from dotenv import load_dotenv

load_dotenv()

# ==========================
# Kafka
# ==========================

BROKER_ADDRESS = [
    "192.168.0.131:9092",
    "192.168.0.131:9093",
    "192.168.0.131:9094",
]
TOPIC_NAME = "coin_rates"

# ==========================
# API
# ==========================

API_KEY = os.getenv("API_TOKEN")

# ==========================
# PostgreSQL
# ==========================

DB_CONFIG = {

    "dbname": "coindb",

    "user": "coin_user",

    "password": "coin_pass",

    "host": "localhost",

    "port": 6432

}