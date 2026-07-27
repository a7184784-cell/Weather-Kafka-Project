import os
import sys
import json
import time
import datetime

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

# =====================================================
# Import Config
# =====================================================

sys.path.append(
    os.path.abspath(
        os.path.join(os.path.dirname(__file__), "..", "config")
    )
)

# =====================================================
# Import Utils
# =====================================================

sys.path.append(
    os.path.abspath(
        os.path.join(os.path.dirname(__file__), "..", "utils")
    )
)

import config
import utils


# =====================================================
# Create Kafka Producer
# =====================================================

def create_producer():

    while True:

        try:

            producer = KafkaProducer(

                bootstrap_servers=config.BROKER_ADDRESS,

                value_serializer=lambda v: json.dumps(v).encode("utf-8"),

                key_serializer=lambda k: k.encode("utf-8"),

                acks="all",

                retries=5,

                linger_ms=20,

                request_timeout_ms=30000

            )

            print("Connected to Kafka.")

            return producer

        except NoBrokersAvailable:

            print("Kafka is not available... retrying in 5 seconds.")

            time.sleep(5)


# =====================================================
# Create Producer
# =====================================================

producer = create_producer()

print("=" * 60)
print("Weather Producer Started")
print("=" * 60)


# =====================================================
# Main Loop
# =====================================================

while True:

    try:

        # جلب بيانات الطقس
        data = utils.get_weather(

            config.API_KEY,

            config.CITY

        )

        if data is None:

            print("API returned no data.")

            time.sleep(60)

            continue

        # إضافة وقت الإرسال
        now = datetime.datetime.utcnow()

        data["ts_utc"] = now.isoformat()

        # ==========================================
        # Print Data
        # ==========================================

        print("\n===================================")

        print("City        :", data["city"])

        print("Temperature :", data["temperature"], "°C")

        print("Humidity    :", data["humidity"], "%")

        print("Pressure    :", data["pressure"], "hPa")

        print("Wind Speed  :", data["wind_speed"], "m/s")

        print("Description :", data["description"])

        print("Time        :", data["ts_utc"])

        print("===================================\n")


        # ==========================================
        # Send To Kafka
        # ==========================================

        future = producer.send(

            topic=config.TOPIC_NAME,

            key="weather",

            value=data

        )

        future.get(timeout=10)

        print("Weather sent successfully.\n")

    except Exception as e:

        print(f"Error : {e}")

    # تحديث كل دقيقة
    time.sleep(60)