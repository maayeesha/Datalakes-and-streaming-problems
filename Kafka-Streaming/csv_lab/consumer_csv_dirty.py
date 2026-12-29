from kafka import KafkaConsumer
import csv
from datetime import datetime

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

seen_ids = set()

def check_row(row):
    if len(row) != 4:
        return f"wrong number of fields ({len(row)})"
    transaction_id, user_id, amount, timestamp = row
    if transaction_id in seen_ids:
        return "duplicate transaction_id"
    if not user_id.isdigit():
        return f"user_id is not a number: {user_id!r}"
    try:
        float(amount)
    except ValueError:
        return f"amount is not a number: {amount!r}"
    try:
        datetime.strptime(timestamp, "%Y-%m-%d %H:%M:%S")
    except ValueError:
        return f"bad timestamp: {timestamp!r}"
    seen_ids.add(transaction_id)
    return None

for msg in consumer:
    problem = check_row(msg.value)
    if problem:
        print(f"[BAD] offset={msg.offset} {msg.value} -> {problem}")
    else:
        print(f"[OK]  offset={msg.offset} {msg.value}")