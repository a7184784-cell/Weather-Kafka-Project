import os
import sys
import json # the api sends json data
import time # for retrying connection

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

    while True: # لا توقف البرناج لو كافكا توقف

        try:

            consumer = KafkaConsumer(

                config.TOPIC_NAME, # name of topic

                bootstrap_servers=config.BROKER_ADDRESS, # brockers

                group_id="exchange-group", # consumer group id

                auto_offset_reset="latest", # offset . read from last message no from the bigging

                enable_auto_commit=True, # auto_commit , after read message commit عشان ما  ترجع من الرساله الاولى 

                value_deserializer=safe_deserializer #  convert bytes to dictionary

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

    while True: # لو قواعد البيانات موقفة لا توقف البرنامج 

        try:

            conn = psycopg2.connect(**config.DB_CONFIG) # خذ القاموس وارسله ك بارمتر **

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

CREATE TABLE IF NOT EXISTS fx_rates (

    ts_utc TIMESTAMPTZ PRIMARY KEY,

    base TEXT NOT NULL,

    yer NUMERIC,

    sar NUMERIC,

    source TEXT

);

""")

conn.commit()

print("=" * 60)
print("Exchange Consumer Started")
print("=" * 60)

# ==========================================
# Consume Messages
# ==========================================

try: # عشان كل رساله تجي يعبيها 

    for message in consumer:

        data = message.value

        if data is None:

            continue

        if "conversion_rates" not in data:

            print("Invalid message.")
            continue

        try:

            cur.execute(

                """

                INSERT INTO fx_rates
                (
                    ts_utc,
                    base,
                    yer,
                    sar,
                    source
                )

                VALUES
                (
                    %s, #Parameterized Query.
                    %s,
                    %s,
                    %s, 
                    %s
                ) 

                ON CONFLICT (ts_utc)

                DO NOTHING; # لو الوقت مكرر لا تحفظه  

                """,

                (

                    data["ts_utc"], # الوقت 

                    data["base"], # العمله الاساسية الدولار

                    data["conversion_rates"]["YER"], # سعر الصرف باليمني 

                    data["conversion_rates"]["SAR"], # بالسعودي

                    data["source"]

                )

            )

            conn.commit()

            print("--------------------------------------")
            print("Saved Successfully")
            print("Base :", data["base"])
            print("YER  :", data["conversion_rates"]["YER"])
            print("SAR  :", data["conversion_rates"]["SAR"])
            print("--------------------------------------\n")

        except Exception as e:

            conn.rollback() # عشان لو به خطاء 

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