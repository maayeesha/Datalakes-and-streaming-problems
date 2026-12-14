
from kafka import KafkaConsumer
import csv

consumer = KafkaConsumer(
    'transactions_dirty',
    bootstrap_servers=['127.0.0.1:9092'],
    group_id='transactions-dirty-test',
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    key_deserializer=lambda k: k.decode('utf-8') if k else None,
    value_deserializer=lambda v: next(csv.reader([v.decode('utf-8')]))
)

print("Topics:", consumer.topics())
print("Partitions:", consumer.partitions_for_topic('transactions_dirty'))
print("Waiting for dirty CSV messages...")

for msg in consumer:
    print("Received key:", msg.key)
    print("Received value:", msg.value)