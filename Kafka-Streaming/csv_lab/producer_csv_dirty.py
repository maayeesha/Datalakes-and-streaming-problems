
#Write your csv producer code here
import time
from kafka import KafkaProducer
import csv

producer = KafkaProducer(
    bootstrap_servers=['127.0.0.1:9092'],
    key_serializer=str.encode,
    value_serializer=str.encode
)


csv_path = 'D:/Class/PSL_Sem_3/datalakes-and-streaming/Kafka-Streaming/csv_lab/data/transactions_dirty.csv'

with open(csv_path, 'r') as f:
    reader = csv.reader(f)
    next(reader) 
    for row in reader:
        print(row)
        key = row[0]  
        value = ','.join(row[1:])  
        producer.send('transactions_dirty', key=key, value=value)

        print(f"Sent: {row}")
        time.sleep(1)

producer.flush()
producer.close()
print("CSV data successfully sent to Kafka!")
