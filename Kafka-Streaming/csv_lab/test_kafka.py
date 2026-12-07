from kafka import KafkaClient

try:
    client = KafkaClient(
        bootstrap_servers='localhost:9092',
        request_timeout_ms=5000
    )

    print("Kafka connection successful!")
    print("Broker version:", client.check_version())

    client.close()

except Exception as e:
    print("Kafka connection failed:")
    print(repr(e))