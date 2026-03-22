from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from datetime import datetime
from decimal import Decimal
import psycopg2
import psycopg2.extras
import pika
import json

app = FastAPI(title="Microservicio Pedidos", version="1.0.0")

# Configuracion PostgreSQL
DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "user": "postgres",
    "password": "postgres123",
    "database": "pedidos_db"
}

# Modelos Pydantic
class PedidoBase(BaseModel):
    precio: float
    metodo_pago: str
    id_cliente: int

class PedidoResponse(PedidoBase):
    id: int
    fecha_creacion: datetime

def get_connection():
    return psycopg2.connect(**DB_CONFIG)

def send_to_rabbitmq(queue: str, data: dict):
    """Envia mensaje a RabbitMQ"""
    try:
        connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
        channel = connection.channel()
        channel.queue_declare(queue=queue)
        channel.basic_publish(
            exchange='',
            routing_key=queue,
            body=json.dumps(data)
        )
        connection.close()
        print(f" [x] Enviado a {queue}: {data}")
    except Exception as e:
        print(f" [!] Error enviando a RabbitMQ: {e}")

def init_db():
    """Crea la tabla si no existe"""
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS pedidos (
            id SERIAL PRIMARY KEY,
            precio DECIMAL(10,2) NOT NULL,
            metodo_pago VARCHAR(50) NOT NULL,
            id_cliente INT NOT NULL,
            fecha_creacion TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    conn.commit()
    cursor.close()
    conn.close()

@app.on_event("startup")
def startup():
    init_db()

# ==================== CRUD ====================

@app.get("/pedidos/")
def listar_pedidos():
    conn = get_connection()
    cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
    cursor.execute("SELECT * FROM pedidos ORDER BY id ASC")
    pedidos = cursor.fetchall()
    cursor.close()
    conn.close()

    # Convertir Decimal a float para JSON
    for p in pedidos:
        p['precio'] = float(p['precio'])
        p['fecha_creacion'] = str(p['fecha_creacion'])

    return {"status": "ok", "total": len(pedidos), "data": pedidos}

@app.get("/pedidos/{pedido_id}")
def obtener_pedido(pedido_id: int):
    conn = get_connection()
    cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
    cursor.execute("SELECT * FROM pedidos WHERE id = %s", (pedido_id,))
    pedido = cursor.fetchone()
    cursor.close()
    conn.close()

    if not pedido:
        raise HTTPException(status_code=404, detail="Pedido no encontrado")

    pedido['precio'] = float(pedido['precio'])
    pedido['fecha_creacion'] = str(pedido['fecha_creacion'])
    return {"status": "ok", "data": pedido}

@app.get("/pedidos/cliente/{cliente_id}")
def pedidos_por_cliente(cliente_id: int):
    conn = get_connection()
    cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
    cursor.execute("SELECT * FROM pedidos WHERE id_cliente = %s ORDER BY id ASC", (cliente_id,))
    pedidos = cursor.fetchall()
    cursor.close()
    conn.close()

    for p in pedidos:
        p['precio'] = float(p['precio'])
        p['fecha_creacion'] = str(p['fecha_creacion'])

    return {"status": "ok", "total": len(pedidos), "data": pedidos}

@app.post("/pedidos/")
def crear_pedido(pedido: PedidoBase):
    """
    Crea un pedido de forma ASINCRONA.
    No valida el cliente inmediatamente - envia mensaje a RabbitMQ.
    El consumer de Clientes procesara la validacion cuando este disponible.
    """
    # Crear pedido directamente en PostgreSQL
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute(
        "INSERT INTO pedidos (precio, metodo_pago, id_cliente) VALUES (%s, %s, %s) RETURNING id",
        (pedido.precio, pedido.metodo_pago, pedido.id_cliente)
    )
    nuevo_id = cursor.fetchone()[0]
    conn.commit()
    cursor.close()
    conn.close()

    # Enviar mensaje a cola (NO espera respuesta - Fire and Forget)
    send_to_rabbitmq("cola_pedidos_nuevos", {
        "action": "pedido_creado",
        "id_pedido": nuevo_id,
        "id_cliente": pedido.id_cliente,
        "precio": pedido.precio
    })

    print(f" [v] Pedido {nuevo_id} creado. Mensaje enviado a cola_pedidos_nuevos")

    return {
        "status": "ok",
        "message": "Pedido creado exitosamente (procesamiento asincrono)",
        "id": nuevo_id
    }

@app.put("/pedidos/{pedido_id}")
def actualizar_pedido(pedido_id: int, pedido: PedidoBase):
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute(
        "UPDATE pedidos SET precio = %s, metodo_pago = %s, id_cliente = %s WHERE id = %s",
        (pedido.precio, pedido.metodo_pago, pedido.id_cliente, pedido_id)
    )
    affected = cursor.rowcount
    conn.commit()
    cursor.close()
    conn.close()

    if affected == 0:
        raise HTTPException(status_code=404, detail="Pedido no encontrado")
    return {"status": "ok", "message": f"Pedido {pedido_id} actualizado"}

@app.delete("/pedidos/{pedido_id}")
def eliminar_pedido(pedido_id: int):
    conn = get_connection()
    cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

    # Primero obtenemos el id_cliente para notificar
    cursor.execute("SELECT id_cliente FROM pedidos WHERE id = %s", (pedido_id,))
    pedido = cursor.fetchone()

    if not pedido:
        cursor.close()
        conn.close()
        raise HTTPException(status_code=404, detail="Pedido no encontrado")

    id_cliente = pedido['id_cliente']

    # Eliminamos el pedido
    cursor.execute("DELETE FROM pedidos WHERE id = %s", (pedido_id,))
    conn.commit()
    cursor.close()
    conn.close()

    # Notificar a Clientes via RabbitMQ
    send_to_rabbitmq("cola_pedidos_eliminados", {
        "action": "pedido_eliminado",
        "id_pedido": pedido_id,
        "id_cliente": id_cliente
    })

    return {"status": "ok", "message": f"Pedido {pedido_id} eliminado"}
