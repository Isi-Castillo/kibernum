import json
import random
import time
from kafka import KafkaProducer


producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)


user_ids = [1, 2, 3, 4, 5, 6, 7, 8]
products = ["Laptop", "Mouse", "Teclado", "Monitor", "Webcam"]
event_types = ["click_producto", "agregar_al_carrito", "compra_realizada"]

print("Iniciando simulación de eventos... Presiona Ctrl+C para detener.")

try:
    while True:
        evento = {
            "timestamp": time.strftime('%Y-%m-%d %H:%M:%S'),
            "user_id": random.choice(user_ids),
            "event_type": random.choice(event_types),
            "details": { "product_name": random.choice(products) }
        }
        
        producer.send('user-activity', evento)
        print(f"Evento enviado: {evento}")
        
        time.sleep(random.uniform(0.5, 2.0))

except KeyboardInterrupt:
    print("Simulación detenida por el usuario.")
finally:
    producer.flush()
    producer.close()
    print("Productor cerrado.")