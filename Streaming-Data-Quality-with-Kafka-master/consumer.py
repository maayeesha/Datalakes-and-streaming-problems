import json
from kafka import KafkaConsumer, KafkaProducer

consumer = KafkaConsumer(
    'dq-raw-5',
    bootstrap_servers=['127.0.0.1:9092'],
    group_id='dq-group-5',
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    value_deserializer=lambda v: v.decode('utf-8', errors='replace'),
)

producer = KafkaProducer(
    bootstrap_servers=['127.0.0.1:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
)

REQUIRED = ["ORIGIN_COUNTRY_NAME", "DEST_COUNTRY_NAME", "count"]
seen_routes = set()


def clean_name(name):
    if not isinstance(name, str) or not name.strip():
        return None
    name = name.strip()
    return name[0].upper() + name[1:]  


def clean_count(count):
    if isinstance(count, bool):
        return None
    if isinstance(count, int):
        return count
    if isinstance(count, str) and count.strip().isdigit():
        return int(count.strip())             
    return None


def validate(raw):
    try:
        record = json.loads(raw)
    except json.JSONDecodeError:
        return None, "not valid JSON"
    if not isinstance(record, dict):
        return None, "not a JSON object"
    for field in REQUIRED:
        if field not in record:
            return None, f"missing field: {field}"
    origin = clean_name(record["ORIGIN_COUNTRY_NAME"])
    dest = clean_name(record["DEST_COUNTRY_NAME"])
    if origin is None or dest is None:
        return None, "empty or null country"
    count = clean_count(record["count"])
    if count is None:
        return None, f"count is not a number: {record['count']!r}"
    if count < 0:
        return None, f"negative count: {count}"
    
    return {"ORIGIN_COUNTRY_NAME": origin, "DEST_COUNTRY_NAME": dest, "count": count}, None


valid = invalid = 0
print("Waiting for messages...")
for msg in consumer:
    try:
        clean, reason = validate(msg.value)
        if clean is not None:
            route = (clean["ORIGIN_COUNTRY_NAME"], clean["DEST_COUNTRY_NAME"])
            if route in seen_routes:
                clean, reason = None, "duplicate route"
            else:
                seen_routes.add(route)
    except Exception as e:                       
        clean, reason = None, f"unexpected error: {e}"

    if clean is not None:
        producer.send('dq-clean-5', value=clean)
        valid += 1
        print(f"[VALID]   offset={msg.offset} {clean}")
    else:
        producer.send('dq-invalid-5', value={"raw": msg.value, "reason": reason})
        invalid += 1
        print(f"[INVALID] offset={msg.offset} {reason}: {msg.value}")
    print(f"          totals so far: {valid} valid, {invalid} invalid")