import os
from dotenv import load_dotenv

# تحميل متغيرات البيئة من ملف .env
load_dotenv()

# ==========================
# Kafka
# ==========================

BROKER_ADDRESS = [
    "192.168.131.1:9092",
    "192.168.131.1:9093",
    "192.168.131.1:9094",
]

# اسم الـ Topic
TOPIC_NAME = "weather_data"

# ==========================
# Weather API
# ==========================

# مفتاح الـ API
API_KEY = os.getenv("WEATHER_API_KEY")

# المدينة المطلوبة
CITY = os.getenv("CITY")

# ==========================
# PostgreSQL
# ==========================

DB_CONFIG = {

    "dbname": "weather",

    "user": "weather_user",

    "password": "weather_pass",

    "host": "localhost",

    "port": 6432

}