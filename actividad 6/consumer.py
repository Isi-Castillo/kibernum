import json
from kafka import KafkaConsumer

consumer = KafkaConsumer(
    'user-activity',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    group_id='procesadores-locales-1',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

print("Todo ok. Para recibir eventos")

try:
    for message in consumer:
        print(f"Evento recibido: {message.value}")

except KeyboardInterrupt:
    print("Consumidor detenido por el usuario.")
finally:
    consumer.close()
    print("Consumidor cerrado.")