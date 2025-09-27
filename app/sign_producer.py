import time
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

# Retry konekcije dok Kafka ne bude spremna
producer = None
while producer is None:
    try:
        producer = KafkaProducer(
            bootstrap_servers=['kafka:9092'],
            value_serializer=lambda v: v.encode('utf-8')
        )
    except NoBrokersAvailable:
        print("Kafka nije spremna, ponovni pokušaj za 5 sekundi...")
        time.sleep(5)

# Otvorimo csv fajl znakova i pošaljemo redove u temu 'signs'
with open('signs.csv', 'r') as f:
    next(f)  # preskoči header
    for line in f:
        producer.send('signs', value=line.strip())
        print(f"Sent sign: {line.strip()}")
        time.sleep(1)  # simulacija real-time slanja

producer.flush()
