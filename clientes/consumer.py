#!/usr/bin/env python
"""
Consumer de RabbitMQ para el microservicio de Clientes.
Escucha las colas de pedidos para actualizar cantidad_pedidos.
"""
import pika
import json
import mysql.connector
import sys
import os

# Configuracion MySQL
DB_CONFIG = {
    "host": "localhost",
    "port": 3306,
    "user": "root",
    "password": "root123",
    "database": "clientes_db"
}

def get_connection():
    return mysql.connector.connect(**DB_CONFIG)

def incrementar_pedidos(cliente_id: int):
    """Incrementa cantidad_pedidos del cliente"""
    try:
        conn = get_connection()
        cursor = conn.cursor()
        cursor.execute(
            "UPDATE clientes SET cantidad_pedidos = cantidad_pedidos + 1 WHERE id = %s",
            (cliente_id,)
        )
        conn.commit()
        affected = cursor.rowcount
        cursor.close()
        conn.close()

        if affected > 0:
            print(f" [v] Cliente {cliente_id}: cantidad_pedidos incrementado")
        else:
            print(f" [!] Cliente {cliente_id} no encontrado")
    except Exception as e:
        print(f" [x] Error al incrementar pedidos: {e}")

def decrementar_pedidos(cliente_id: int):
    """Decrementa cantidad_pedidos del cliente"""
    try:
        conn = get_connection()
        cursor = conn.cursor()
        cursor.execute(
            "UPDATE clientes SET cantidad_pedidos = cantidad_pedidos - 1 WHERE id = %s AND cantidad_pedidos > 0",
            (cliente_id,)
        )
        conn.commit()
        affected = cursor.rowcount
        cursor.close()
        conn.close()

        if affected > 0:
            print(f" [v] Cliente {cliente_id}: cantidad_pedidos decrementado")
        else:
            print(f" [!] Cliente {cliente_id} no encontrado o ya tiene 0 pedidos")
    except Exception as e:
        print(f" [x] Error al decrementar pedidos: {e}")

def callback_nuevo_pedido(ch, method, properties, body):
    """Callback cuando se crea un pedido"""
    try:
        mensaje = json.loads(body.decode())
        print(f" [x] Recibido pedido nuevo: {mensaje}")
        cliente_id = mensaje.get("id_cliente")
        if cliente_id:
            incrementar_pedidos(cliente_id)
    except json.JSONDecodeError:
        print(" [x] Error: Mensaje no es JSON valido")

def callback_pedido_eliminado(ch, method, properties, body):
    """Callback cuando se elimina un pedido"""
    try:
        mensaje = json.loads(body.decode())
        print(f" [x] Recibido pedido eliminado: {mensaje}")
        cliente_id = mensaje.get("id_cliente")
        if cliente_id:
            decrementar_pedidos(cliente_id)
    except json.JSONDecodeError:
        print(" [x] Error: Mensaje no es JSON valido")

def main():
    # Conectar a RabbitMQ
    connection = pika.BlockingConnection(pika.ConnectionParameters(host='localhost'))
    channel = connection.channel()

    # Declarar las colas
    channel.queue_declare(queue='cola_pedidos_nuevos')
    channel.queue_declare(queue='cola_pedidos_eliminados')

    # Configurar consumidores
    channel.basic_consume(
        queue='cola_pedidos_nuevos',
        on_message_callback=callback_nuevo_pedido,
        auto_ack=True
    )
    channel.basic_consume(
        queue='cola_pedidos_eliminados',
        on_message_callback=callback_pedido_eliminado,
        auto_ack=True
    )

    print(' [*] Consumer Clientes activo. Esperando mensajes de RabbitMQ...')
    print(' [*] Escuchando: cola_pedidos_nuevos, cola_pedidos_eliminados')
    print(' [*] Comunicacion 100% ASINCRONA - Los mensajes quedan en cola si el consumer esta apagado')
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
