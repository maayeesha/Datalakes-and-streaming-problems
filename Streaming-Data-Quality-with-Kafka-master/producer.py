import logging
logging.basicConfig(level=logging.INFO)

import os
import time
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=['127.0.0.1:9092'],
    value_serializer=lambda v: v.encode('utf-8'),
    retries=5
)

data_path = os.path.join(os.path.dirname(__file__), 'flights_summary.json')

with open(data_path, 'r', encoding='utf-8') as f:
    for line in f:
        line = line.rstrip('\n')
        if not line.strip():
            continue
        producer.send('dq-raw-5', value=line).get(timeout=10)
        print(f"Sent: {line}")
        time.sleep(0.5)

producer.flush()
producer.close()
print("All lines sent")