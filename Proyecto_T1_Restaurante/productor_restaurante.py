import json
import random
import time
from datetime import datetime
from confluent_kafka import Producer

# Configuración de conexión al Kafka local (puerto 9092)
conf = {'bootstrap.servers': 'localhost:9092'}
producer = Producer(conf)

platos = [
    ("Hamburguesa Chedar", 16.50),
    ("Menú Mega Sabroso", 68.00),
    ("Plato Especial", 85.00),
    ("Pizza Margarita", 14.00),
    ("Paella para 4", 62.00),
    ("Ensalada", 11.50)
]
canales = ["ONLINE", "SALA"]
estados_cocina = ["RECIBIDO", "EN_PREPARACION", "LISTO", "ENTREGADO"]
metodos_pago = ["TARJETA", "EFECTIVO", "BIZUM"]
clientes = ["ana@gmail.com", "carlos@gmail.com", "laura@gmail.com", "diego@gmail.com"]

def reporte_entrega(err, msg):
    if err is not None:
        print(f"[ERROR] Fallo al enviar: {err}")
    else:
        print(f"[CORRECTO] Topic: {msg.topic()} | Partición: {msg.partition()} | Clave: {msg.key().decode('utf-8')}")

contador = 1000
print("")
print("Iniciando simulación del restaurante...")
print("")

try:
    while True:
        contador += 1
        pedido_id = f"PED-{contador}"
        ahora = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        plato, precio = random.choice(platos)
        email = random.choice(clientes)
        canal = random.choice(canales)

        # 1. Evento para el topic 'pedidos-creados'
        evento_pedido = {
            "pedido_id": pedido_id,
            "canal": canal,
            "cliente_email": email,
            "plato_principal": plato,
            "total_euros": precio,
            "timestamp_evento": ahora
        }
        producer.produce(
            "pedidos-creados",
            key=pedido_id.encode("utf-8"),
            value=json.dumps(evento_pedido).encode("utf-8"),
            callback=reporte_entrega
        )

        # 2. Evento para el topic 'pedidos-cocina'
        evento_cocina = {
            "pedido_id": pedido_id,
            "estado": random.choice(estados_cocina),
            "tiempo_estimado_min": random.randint(5, 25),
            "timestamp_evento": ahora
        }
        producer.produce(
            "pedidos-cocina",
            key=pedido_id.encode("utf-8"),
            value=json.dumps(evento_cocina).encode("utf-8"),
            callback=reporte_entrega
        )

        # 3. Evento para el topic 'pagos-procesados'
        evento_pago = {
            "pago_id": f"PAG-{contador}",
            "pedido_id": pedido_id,
            "metodo_pago": random.choice(metodos_pago),
            "importe": precio,
            "propina": round(random.uniform(0, 5.0), 2),
            "timestamp_evento": ahora
        }
        producer.produce(
            "pagos-procesados",
            key=pedido_id.encode("utf-8"),
            value=json.dumps(evento_pago).encode("utf-8"),
            callback=reporte_entrega
        )

        producer.flush()
        print("")
        print(f"-- Enviado pedido: {pedido_id} ({plato} - {precio}€) --")
        print("")
        time.sleep(2)

except KeyboardInterrupt:
    print("")
    print("\nSimulación finalizada.")
    print("")
