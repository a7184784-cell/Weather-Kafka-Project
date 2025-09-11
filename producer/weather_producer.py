import time
import json
import datetime
from kafka import KafkaProducer
import sys
import os
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'config')))
import config
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'utils')))
import utils

producer = KafkaProducer(
    bootstrap_servers=config.BROKER_ADDRESS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)
print(" Producer started. Fetching exchange rates...")

while True:
    print("Hiiiiiiiiiiii")
    data = utils.get_exchange(config.API_KEY, "USD")
    
    # Debug: اطبع البيانات فور جلبها
    print("Debug: fetched data =", data)
    
    if data:
        now = datetime.datetime.utcnow()
        data['ts_utc'] = now.isoformat()
        print(f" Fetched exchange rates: {data['conversion_rates']} at {data['ts_utc']}")

        producer.send(
            config.TOPIC_NAME,
            key=b"exchange",
            value=data
        )
        producer.flush()  # ارسال فوري
        print(f" Sent exchange rates for {data['base']}")
    else:
        print(" No data fetched from API")

    time.sleep(60)  # كل دقيقة
