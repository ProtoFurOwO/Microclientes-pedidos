from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
import mysql.connector
import pika
import json

app = FastAPI(title="Microservicio Clientes", version="1.0.0")

# Configuracion MySQL
DB_CONFIG = {
    "host": "localhost",
    "port": 3306,
    "user": "root",
    "password": "root123",
    "database": "clientes_db"
}

# Modelo Pydantic
class ClienteBase(BaseModel):
    nombre: str
    telefono: str
    email: str

class ClienteResponse(ClienteBase):
    id: int
    cantidad_pedidos: int

def get_connection():
    return mysql.connector.connect(**DB_CONFIG)

def init_db():
    """Crea la tabla si no existe"""
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS clientes (
            id INT AUTO_INCREMENT PRIMARY KEY,
            nombre VARCHAR(100) NOT NULL,
            telefono VARCHAR(20) NOT NULL,
            email VARCHAR(100) NOT NULL,
            cantidad_pedidos INT DEFAULT 0
        )
    """)
    conn.commit()
    cursor.close()
    conn.close()

@app.on_event("startup")
def startup():
    init_db()

# ==================== CRUD ====================

@app.get("/clientes/")
def listar_clientes():
    conn = get_connection()
    cursor = conn.cursor(dictionary=True)
    cursor.execute("SELECT * FROM clientes ORDER BY id ASC")
    clientes = cursor.fetchall()
    cursor.close()
    conn.close()
    return {"status": "ok", "total": len(clientes), "data": clientes}

@app.get("/clientes/{cliente_id}")
def obtener_cliente(cliente_id: int):
    conn = get_connection()
    cursor = conn.cursor(dictionary=True)
    cursor.execute("SELECT * FROM clientes WHERE id = %s", (cliente_id,))
    cliente = cursor.fetchone()
    cursor.close()
    conn.close()

    if not cliente:
        raise HTTPException(status_code=404, detail="Cliente no encontrado")
    return {"status": "ok", "data": cliente}

@app.post("/clientes/")
def crear_cliente(cliente: ClienteBase):
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute(
        "INSERT INTO clientes (nombre, telefono, email) VALUES (%s, %s, %s)",
        (cliente.nombre, cliente.telefono, cliente.email)
    )
    conn.commit()
    nuevo_id = cursor.lastrowid
    cursor.close()
    conn.close()

    return {
        "status": "ok",
        "message": "Cliente creado exitosamente",
        "id": nuevo_id
    }

@app.put("/clientes/{cliente_id}")
def actualizar_cliente(cliente_id: int, cliente: ClienteBase):
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute(
        "UPDATE clientes SET nombre = %s, telefono = %s, email = %s WHERE id = %s",
        (cliente.nombre, cliente.telefono, cliente.email, cliente_id)
    )
    affected = cursor.rowcount
    conn.commit()
    cursor.close()
    conn.close()

    if affected == 0:
        raise HTTPException(status_code=404, detail="Cliente no encontrado")
    return {"status": "ok", "message": f"Cliente {cliente_id} actualizado"}

@app.delete("/clientes/{cliente_id}")
def eliminar_cliente(cliente_id: int):
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute("DELETE FROM clientes WHERE id = %s", (cliente_id,))
    affected = cursor.rowcount
    conn.commit()
    cursor.close()
    conn.close()

    if affected == 0:
        raise HTTPException(status_code=404, detail="Cliente no encontrado")
    return {"status": "ok", "message": f"Cliente {cliente_id} eliminado"}
