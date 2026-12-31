# Write your kafka producer code here
import csv
import json
import os
import sys
import time
from kafka import KafkaProducer

LAB_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.append(LAB_DIR)       
    
from utils.schema import csv_row_to_event

producer = KafkaProducer(
    bootstrap_servers=['127.0.0.1:9092'],
    key_serializer=str.encode,
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    retries=5,
)

csv_path = os.path.join(LAB_DIR, 'data', 'transactions.csv')

with open(csv_path, newline='') as f:
    for row in csv.DictReader(f):
        event = csv_row_to_event(row)
        producer.send('transactions-stream', key=str(event['user_id']), value=event).get(timeout=10)
        print(f"Sent: {event}")
        time.sleep(0.5)

producer.flush()
producer.close()
print("All transactions sent.")
