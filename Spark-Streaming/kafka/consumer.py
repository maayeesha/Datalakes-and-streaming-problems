# Write your kafka consumer debugger code here 
from kafka import KafkaConsumer

consumer = KafkaConsumer(
    'transactions-stream',
    bootstrap_servers=['127.0.0.1:9092'],
    group_id=None,
    enable_auto_commit=False,
    auto_offset_reset='earliest',
    key_deserializer=lambda k: k.decode('utf-8') if k else None,
    value_deserializer=lambda v: v.decode('utf-8'),
)

print("showing message in thr 'transactions-stream' topic")

for msg in consumer:
    print(f"partition={msg.partition} offset={msg.offset} key={msg.key} value={msg.value}")