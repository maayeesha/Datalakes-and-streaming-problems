import time
from kafka import KafkaProducer
import json

producer = KafkaProducer(
    bootstrap_servers=['127.0.0.1:9092'],
    key_serializer=lambda k: k.encode('utf-8'),
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

json_path = 'D:\\Class\\PSL_Sem_3\\datalakes-and-streaming\\Kafka-Streaming\\json_lab\\2015-summary.json'

with open(json_path, 'r', encoding='utf-8') as f:
    for line in f:
        if not line.strip():
            continue

        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            print(f"Skipping malformed line: {line.strip()}")
            continue

        print(row)

        key = row['ORIGIN_COUNTRY_NAME']
        value = row

        producer.send(
            'flights',
            key=key,
            value=value
        )

        print(f"Sent: {row}")
        time.sleep(1)

producer.flush()
producer.close()

print("JSON data successfully sent to Kafka!")