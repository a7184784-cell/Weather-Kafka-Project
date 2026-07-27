import os
import sys
import json
import time

import psycopg2
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

# ==========================================
# Import Config
# ==========================================

sys.path.append(
    os.path.abspath(
        os.path.join(os.path.dirname(__file__), "..", "config")
    )
)

import config

# ==========================================
# JSON Deserializer
# ==========================================

def safe_deserializer(message):

    if message is None:
        return None

    try:
        return json.loads(message.decode("utf-8"))

    except Exception as e:
        print(f"JSON Decode Error : {e}")
        return None


# ==========================================
# Connect Kafka
# ==========================================

def create_consumer():

    while True:

        try:

            consumer = KafkaConsumer(

                config.TOPIC_NAME,

                bootstrap_servers=config.BROKER_ADDRESS,

                group_id="weather-group",

                auto_offset_reset="latest",

                enable_auto_commit=True,

                value_deserializer=safe_deserializer

            )

            print("Connected to Kafka.")
            return consumer

        except NoBrokersAvailable:

            print("Kafka is not available... retrying in 5 seconds.")
            time.sleep(5)


# ==========================================
# Connect PostgreSQL
# ==========================================

def connect_db():

    while True:

        try:

            conn = psycopg2.connect(**config.DB_CONFIG)

            conn.autocommit = False

            print("Connected to PostgreSQL.")

            return conn

        except Exception as e:

            print(f"Database Connection Error : {e}")

            time.sleep(5)


consumer = create_consumer()

conn = connect_db()

cur = conn.cursor()

# ==========================================
# Create Table
# ==========================================

cur.execute("""

CREATE TABLE IF NOT EXISTS weather_data (

    ts_utc TIMESTAMPTZ PRIMARY KEY,

    city TEXT NOT NULL,

    temperature NUMERIC,

    humidity INTEGER,

    pressure INTEGER,

    wind_speed NUMERIC,

    description TEXT,

    source TEXT

);

""")

conn.commit()

print("=" * 60)
print("Weather Consumer Started")
print("=" * 60)

# ==========================================
# Consume Messages
# ==========================================

try:

    for message in consumer:

        data = message.value

        if data is None:

            continue

        if "temperature" not in data:

            print("Invalid weather message.")
            continue

        try:

            cur.execute(

                """

                INSERT INTO weather_data
                (
                    ts_utc,
                    city,
                    temperature,
                    humidity,
                    pressure,
                    wind_speed,
                    description,
                    source
                )

                VALUES
                (
                    %s,
                    %s,
                    %s,
                    %s,
                    %s,
                    %s,
                    %s,
                    %s
                )

                ON CONFLICT (ts_utc)

                DO NOTHING;

                """,

                (

                    data["ts_utc"],

                    data["city"],

                    data["temperature"],

                    data["humidity"],

                    data["pressure"],

                    data["wind_speed"],

                    data["description"],

                    data["source"]

                )

            )

            conn.commit()

            print("--------------------------------------")
            print("Saved Successfully")
            print("City        :", data["city"])
            print("Temperature :", data["temperature"], "°C")
            print("Humidity    :", data["humidity"], "%")
            print("Pressure    :", data["pressure"], "hPa")
            print("Wind Speed  :", data["wind_speed"], "m/s")
            print("Description :", data["description"])
            print("--------------------------------------\n")

        except Exception as e:

            conn.rollback()

            print(f"Insert Error : {e}")

except KeyboardInterrupt:

    print("\nConsumer stopped.")

finally:

    try:
        cur.close()
        conn.close()
        consumer.close()
    except:
        pass

    print("Connections Closed.")