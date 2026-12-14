# Write your json consumer code here
from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers=['127.0.0.1:9092'],
    group_id='transactions-simple-test',
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    key_deserializer=lambda k: k.decode('utf-8') if k else None,
    value_deserializer=lambda v: json.loads(v.decode('utf-8'))
)

print("Topics:", consumer.topics())
print("Partitions:", consumer.partitions_for_topic('transactions'))
print("Waiting for messages...")

for msg in consumer:
    print("Received key:", msg.key)
    print("Received value:", msg.value)