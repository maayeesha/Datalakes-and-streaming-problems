
from kafka import KafkaConsumer
import csv

consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers=['127.0.0.1:9092'],
    group_id='transactions-test-2',
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    key_deserializer=lambda k: k.decode('utf-8') if k else None,
    value_deserializer=lambda v: next(csv.reader([v.decode('utf-8')]))
)

print("Topics:", consumer.topics())
print("Partitions:", consumer.partitions_for_topic('transactions'))
print("Waiting for messages...")

for msg in consumer:
    print(f"partition={msg.partition} offset={msg.offset} key={msg.key} value={msg.value}")

