# Write your csv to json transformation code here 
def csv_row_to_event(row):
    return {
        "transaction_id": int(row["transaction_id"]),
        "user_id": int(row["user_id"]),
        "amount": float(row["amount"]),
        "timestamp": row["timestamp"],
    }