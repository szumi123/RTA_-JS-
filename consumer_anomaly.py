from kafka import KafkaConsumer
import json
from datetime import datetime

consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers='broker:9092',
    value_deserializer=lambda x: json.loads(x.decode('utf-8')),
    group_id='anomaly_detector_group' 
)

print("Nasłuchuję na anomalie (więcej niż 3 transakcje w 60s dla tego samego usera)")

user_history = {}

for message in consumer:
    tx = message.value
    user_id = tx['user_id']
    
    try:
        current_tx_time = datetime.fromisoformat(tx['timestamp'])
    except ValueError:
        continue 
    
    if user_id not in user_history:
        user_history[user_id] = []
        
    user_history[user_id].append(current_tx_time)
    
    user_history[user_id] = [
        t for t in user_history[user_id] 
        if (current_tx_time - t).total_seconds() <= 60
    ]
    
    if len(user_history[user_id]) > 3:
        print(f" ALERT ANOMALII: Użytkownik {user_id} wykonał {len(user_history[user_id])} transakcji w ciągu ostatnich 60 sekund!")
