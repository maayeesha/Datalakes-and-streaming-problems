import csv, json, os, time
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=['127.0.0.1:9092'],
    key_serializer=str.encode,
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
)

csv_path = os.path.join(os.path.dirname(__file__), '..', 'csv_lab', 'data', 'transactions.csv')

with open(csv_path, newline='') as f:
    for row in csv.DictReader(f):
        event = {
            "transaction_id": int(row["transaction_id"]),
            "user_id": int(row["user_id"]),
            "amount": float(row["amount"]),
            "timestamp": row["timestamp"],
        }
        producer.send('transactions_json', key=str(event["user_id"]), value=event)
        print(f"Sent: {event}")
        time.sleep(0.5)

producer.flush()
producer.close()