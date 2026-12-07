
# from kafka import KafkaConsumer
# import csv

# consumer = KafkaConsumer(
#     'transactions',
#     bootstrap_servers=['127.0.0.1:9092'],
#     group_id='transactions-consumer-group',
#     auto_offset_reset='earliest',
#     enable_auto_commit=True,
#     key_deserializer=lambda k: k.decode('utf-8'),
#     value_deserializer=lambda v: next(csv.reader([v.decode('utf-8')]))
# )

# print("Waiting for messages...")

# for msg in consumer:
#     print("Received key:", msg.key)
#     print("Received value:", msg.value)


from kafka import KafkaConsumer

consumer = KafkaConsumer(
    bootstrap_servers=['127.0.0.1:9092'],
    group_id='transactions-test-group-2',
    auto_offset_reset='earliest',
    enable_auto_commit=False
)

consumer.subscribe(['transactions'])

print("Connected. Waiting for transaction messages...")

try:
    while True:
        records = consumer.poll(timeout_ms=5000)

        if not records:
            print("No messages received in the last 5 seconds.")
            continue

        for topic_partition, messages in records.items():
            for msg in messages:
                key = msg.key.decode('utf-8') if msg.key else None
                value = msg.value.decode('utf-8') if msg.value else None

                print("Key:", key)
                print("Value:", value)
                print("Offset:", msg.offset)
                print("----------------------")

except KeyboardInterrupt:
    print("Consumer stopped.")

finally:
    consumer.close()
