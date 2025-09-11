import json
import sys
import os
from kafka import KafkaConsumer
import psycopg2
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'config')))
import config

def safe_deserializer(m):
    if not m:
        return None
    try:
        return json.loads(m.decode('utf-8'))
    except Exception as e:
        print(f" JSON Decode error: {e} | Raw message: {m}")
        return None

consumer = KafkaConsumer(
    config.TOPIC_NAME,
    bootstrap_servers=config.BROKER_ADDRESS,
    group_id="exchange-group",
    value_deserializer=safe_deserializer
)

conn = psycopg2.connect(**config.DB_CONFIG)
cur = conn.cursor()

cur.execute("""
CREATE TABLE IF NOT EXISTS fx_rates (
    ts_utc timestamptz PRIMARY KEY,
    base text NOT NULL,
    yer numeric,
    sar numeric,
    source text
);
""")
conn.commit()

print(" Consumer started. Waiting for messages...")

try:
    for message in consumer:
        data = message.value

        
        if not data:
            print(" Skipping empty or invalid message")
            continue

        if not isinstance(data, dict) or 'conversion_rates' not in data:
            print(f" Skipping malformed message: {data}")
            continue

        try:
            cur.execute("""
                INSERT INTO fx_rates (ts_utc, base, yer, sar, source)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (ts_utc) DO NOTHING;
            """, (
                data.get('ts_utc'),
                data.get('base'),
                data['conversion_rates'].get('YER'),
                data['conversion_rates'].get('SAR'),
                data.get('source')
            ))
            conn.commit()
            print(f" Saved to DB: {data['conversion_rates']} at {data['ts_utc']}")
        except Exception as e:
            print(" Error saving to DB:", e)

except KeyboardInterrupt:
    print(" Consumer stopped manually.")

finally:
    cur.close()
    conn.close()
    print(" PostgreSQL connection closed.")
