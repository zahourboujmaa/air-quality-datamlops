import json
import psycopg2
from kafka import KafkaConsumer, KafkaProducer

# الاتصال بقاعدة بيانات PostgreSQL
conn = psycopg2.connect(
    host="localhost",
    database="air_quality_db",
    user="admin",
    password="adminpassword",
    port="5432"
)
conn.autocommit = True
cur = conn.cursor()

# إنشاء جدول القياسات تلقائياً
cur.execute("""
CREATE TABLE IF NOT EXISTS air_quality_measurements (
    id SERIAL PRIMARY KEY,
    sensor_id VARCHAR(20),
    timestamp TIMESTAMP,
    lat FLOAT,
    lon FLOAT,
    pm2_5 FLOAT,
    pm10 FLOAT,
    no2 FLOAT,
    o3 FLOAT,
    temperature FLOAT,
    humidity INT,
    is_anomaly BOOLEAN
);
""")

consumer = KafkaConsumer(
    'raw_data',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='latest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("المستقبل (Consumer ETL) قيد التشغيل وينتظر البيانات...")

for message in consumer:
    record = message.value
    m = record.get("measurements", {})
    pm2_5 = m.get("pm2_5", 0)
    pm10 = m.get("pm10", 0)

    # التحقق من صحة البيانات واكتشاف الشذوذ
    if pm2_5 < 0 or pm10 < 0:
        continue

    is_anomaly = bool(pm2_5 > 75.0 or pm10 > 150.0)

    # تخزين البيانات في PostgreSQL
    cur.execute("""
        INSERT INTO air_quality_measurements 
        (sensor_id, timestamp, lat, lon, pm2_5, pm10, no2, o3, temperature, humidity, is_anomaly)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    """, (
        record["sensor_id"], record["timestamp"],
        record["location"]["lat"], record["location"]["lon"],
        pm2_5, pm10, m["no2"], m["o3"], m["temperature"], m["humidity"], is_anomaly
    ))

    # إعادة التوجيه إلى القنوات المناسبة
    producer.send('processed_data', value=record)
    if is_anomaly:
        producer.send('anomalies', value=record)
        print(f"[تنبيه شذوذ] {record['sensor_id']} -> PM2.5={pm2_5}")
    else:
        print(f"[تم الحفظ] {record['sensor_id']} -> PM2.5={pm2_5}")