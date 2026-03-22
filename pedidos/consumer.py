#!/usr/bin/env python
"""
Consumer de RabbitMQ para el microservicio de Pedidos.
Puede usarse para futuras extensiones (ej: validar cliente, notificaciones).
"""
import pika
import json
import psycopg2
import sys
import os

# Configuracion PostgreSQL
DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "user": "postgres",
    "password": "postgres123",
    "database": "pedidos_db"
}

def get_connection():
    return psycopg2.connect(**DB_CONFIG)

def callback_cliente_evento(ch, method, properties, body):
    """Callback para eventos de clientes (futuras extensiones)"""
    try:
        mensaje = json.loads(body.decode())
        print(f" [x] Evento de cliente recibido: {mensaje}")

        action = mensaje.get("action")
        if action == "cliente_eliminado":
            # Podriamos marcar los pedidos del cliente como huerfanos
            cliente_id = mensaje.get("id_cliente")
            print(f" [i] Cliente {cliente_id} fue eliminado")

    except json.JSONDecodeError:
        print(" [x] Error: Mensaje no es JSON valido")

def main():
    # Conectar a RabbitMQ
    connection = pika.BlockingConnection(pika.ConnectionParameters(host='localhost'))
    channel = connection.channel()

    # Declarar cola para eventos de clientes (futuras extensiones)
    channel.queue_declare(queue='cola_eventos_clientes')

    # Configurar consumidor
    channel.basic_consume(
        queue='cola_eventos_clientes',
        on_message_callback=callback_cliente_evento,
        auto_ack=True
    )

    print(' [*] Consumer Pedidos activo. Esperando mensajes de RabbitMQ...')
    print(' [*] Escuchando: cola_eventos_clientes')
    print(' [*] Presiona CTRL+C para salir')

    channel.start_consuming()

if __name__ == '__main__':
    try:
        main()
    except KeyboardInterrupt:
        print('\nInterrumpido')
        try:
            sys.exit(0)
        except SystemExit:
            os._exit(0)
