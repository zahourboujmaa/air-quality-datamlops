import os
import json
import time
import random
from datetime import datetime, timezone
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=os.getenv('KAFKA_BOOTSTRAP_SERVERS','localhost:9092'),
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

sensors = [
    {"id": "CAP_001", "lat": 30.4278, "lon": -9.5981},  # Agadir
    {"id": "CAP_002", "lat": 33.5731, "lon": -7.5898},  # Casablanca
    {"id": "CAP_003", "lat": 34.0209, "lon": -6.8416}   # Rabat
]

print("Demarrage du simulateur de capteurs (Ctrl+C pour arreter)...")

sequence = 0
while True:
    sequence += 1
    sensor = random.choice(sensors)
    # Simuler un pic de pollution avec une probabilité de 10 %.
    is_spike = sequence % 6 == 0 if os.getenv('KAN30_DEMO') == '1' else random.random() < 0.10
    
    data = {
        "sensor_id": sensor["id"],
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "location": {"lat": sensor["lat"], "lon": sensor["lon"]},
        "measurements": {
            "pm2_5": round(random.uniform(80.0, 180.0) if is_spike else random.uniform(5.0, 35.0), 2),
            "pm10": round(random.uniform(120.0, 250.0) if is_spike else random.uniform(10.0, 50.0), 2),
            "no2": round(random.uniform(15.0, 80.0), 2),
            "o3": round(random.uniform(30.0, 110.0), 2),
            "temperature": round(random.uniform(18.0, 32.0), 1),
            "humidity": random.randint(40, 85)
        },
        "status": "active"
    }
    
    producer.send('raw_data', value=data).get(timeout=15)
    print(f"Mesure envoyee -> {data['sensor_id']} | PM2.5: {data['measurements']['pm2_5']}")
    time.sleep(2)