# Write your kafka producer code here
import os
from kafka import KafkaProducer

LAB_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
data_path = os.path.join(LAB_DIR, 'data', 'events_dirty.json')

producer = KafkaProducer(
    bootstrap_servers=['127.0.0.1:9092'],
    value_serializer=lambda v: v.encode('utf-8'),
    retries=5,
)

sent = 0
with open(data_path, 'r', encoding='utf-8') as f:
    for line in f:
        line =line.rstrip('\n')
        if not line.strip():
            continue
        producer.send('sensor-events', value=line).get(timeout=10)  
        sent += 1

producer.flush()
producer.close()
print(f"Sent {sent} lines to 'sensor-events'.")