
# Write your JSON producer code here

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

        row = json.loads(line)

        print(row)

        key = row['ORIGIN_COUNTRY_NAME']
        value = row

        producer.send(
            'transactions',
            key=key,
            value=value
        )

        print(f"Sent: {row}")
        time.sleep(1)

producer.flush()
producer.close()

print("JSON data successfully sent to Kafka!")