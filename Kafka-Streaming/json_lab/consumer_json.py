# Write your json consumer code here
from kafka import KafkaConsumer,KafkaProducer
import json

consumer = KafkaConsumer(
    'flights',
    bootstrap_servers=['127.0.0.1:9092'],
    group_id='flights-group-2',
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    key_deserializer=lambda k: k.decode('utf-8') if k else None,
    value_deserializer=lambda v: v.decode('utf-8'),
)

producer = KafkaProducer(
    bootstrap_servers=['127.0.0.1:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
)

print("Waiting for messages...")
for msg in consumer:
    try:
        event = json.loads(msg.value)
    except json.JSONDecodeError:
        print(f"[MALFORMED] partition={msg.partition} offset={msg.offset}: {msg.value!r}")
        continue
    if not isinstance(event, dict):
        print(f"[MALFORMED] partition={msg.partition} offset={msg.offset}: not a JSON object")
        continue

    origin = event.get('ORIGIN_COUNTRY_NAME')
    dest = event.get('DEST_COUNTRY_NAME')
    count = event.get('count')
    print(f"partition={msg.partition} offset={msg.offset}: {origin} -> {dest}, count={count}")

    if isinstance(count, int) and count >= 100:
        producer.send('flights_filtered', value=event)