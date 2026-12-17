import json
import os
from contextlib import asynccontextmanager
from pathlib import Path

import pika
import psycopg2
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from psycopg2.extras import RealDictCursor
from pydantic import BaseModel

from shared.schemas import OrderCreate, OrderEvent, OrderStatus

load_dotenv()

DB_HOST = os.getenv("DB_HOST", "192.168.56.20")
DB_PORT = int(os.getenv("DB_PORT", "5432"))
DB_NAME = os.getenv("DB_NAME", "taller_db")
DB_USER = os.getenv("DB_USER", "taller_user")
DB_PASSWORD = os.getenv("DB_PASSWORD", "taller_password_123")

RABBIT_HOST = os.getenv("RABBIT_HOST", "192.168.56.20")
RABBIT_PORT = int(os.getenv("RABBIT_PORT", "5672"))
RABBIT_USER = os.getenv("RABBIT_USER", "taller_mq")
RABBIT_PASS = os.getenv("RABBIT_PASS", "taller_mq_123")
RABBIT_QUEUE = os.getenv("RABBIT_QUEUE", "taller_orders_queue")

INDEX_FILE = Path(__file__).resolve().parent.parent / "web" / "index.html"


class StatusUpdate(BaseModel):
    status: OrderStatus


def get_db_connection():
    return psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
    )


def init_db():
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS service_orders (
                    id SERIAL PRIMARY KEY,
                    customer_name VARCHAR(120) NOT NULL,
                    vehicle_plate VARCHAR(20) NOT NULL,
                    service_type VARCHAR(120) NOT NULL,
                    assigned_mechanic VARCHAR(120) NOT NULL DEFAULT 'Alvaro Zabala',
                    notes TEXT,
                    status VARCHAR(20) NOT NULL DEFAULT 'PENDING',
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                """
            )
            cur.execute(
                """
                ALTER TABLE service_orders
                ADD COLUMN IF NOT EXISTS assigned_mechanic VARCHAR(120) NOT NULL DEFAULT 'Alvaro Zabala';
                """
            )
        conn.commit()


def publish_order_event(event: OrderEvent):
    credentials = pika.PlainCredentials(RABBIT_USER, RABBIT_PASS)
    params = pika.ConnectionParameters(
        host=RABBIT_HOST,
        port=RABBIT_PORT,
        credentials=credentials,
        connection_attempts=3,
        retry_delay=1,
    )
    connection = pika.BlockingConnection(params)
    try:
        channel = connection.channel()
        channel.queue_declare(queue=RABBIT_QUEUE, durable=True)
        channel.basic_publish(
            exchange="",
            routing_key=RABBIT_QUEUE,
            body=event.model_dump_json().encode("utf-8"),
            properties=pika.BasicProperties(
                delivery_mode=pika.DeliveryMode.Persistent,
                content_type="application/json",
            ),
        )
    finally:
        if connection.is_open:
            connection.close()


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    yield


app = FastAPI(title="Taller API - VM1", version="0.4.0", lifespan=lifespan)


@app.get("/")
def serve_ui():
    if not INDEX_FILE.exists():
        raise HTTPException(status_code=404, detail="Interfaz web no encontrada")
    return FileResponse(INDEX_FILE)


@app.get("/health")
def health():
    return {"status": "ok", "vm": "vm1-taller-app", "db_host": DB_HOST, "rabbit_host": RABBIT_HOST}


@app.get("/orders")
def list_orders():
    try:
        with get_db_connection() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT * FROM service_orders ORDER BY id DESC;")
                rows = cur.fetchall()
        return {"orders": rows}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Error leyendo órdenes: {exc}") from exc


@app.get("/orders/{order_id}")
def get_order(order_id: int):
    try:
        with get_db_connection() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT * FROM service_orders WHERE id = %s;", (order_id,))
                row = cur.fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Orden no encontrada")
        return {"order": row}
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Error consultando orden: {exc}") from exc


@app.post("/orders", status_code=201)
def create_order(payload: OrderCreate):
    try:
        with get_db_connection() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    """
                    INSERT INTO service_orders (
                        customer_name, vehicle_plate, service_type, assigned_mechanic, notes, status
                    )
                    VALUES (%s, %s, %s, %s, %s, %s)
                    RETURNING id, customer_name, vehicle_plate, service_type, assigned_mechanic, notes, status, created_at;
                    """,
                    (
                        payload.customer_name.strip(),
                        payload.vehicle_plate.strip().upper(),
                        payload.service_type.strip(),
                        payload.assigned_mechanic.strip(),
                        payload.notes,
                        OrderStatus.PENDING.value,
                    ),
                )
                row = cur.fetchone()
            conn.commit()

        event = OrderEvent(
            order_id=row["id"],
            customer_name=row["customer_name"],
            vehicle_plate=row["vehicle_plate"],
            service_type=row["service_type"],
            assigned_mechanic=row["assigned_mechanic"],
            notes=row["notes"],
            status=OrderStatus(row["status"]),
            created_at=row["created_at"],
        )
        publish_order_event(event)
        return {"order": row, "queued": True}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Error creando orden: {exc}") from exc


@app.patch("/orders/{order_id}/status")
def update_order_status_manual(order_id: int, payload: StatusUpdate):
    try:
        with get_db_connection() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT id, status FROM service_orders WHERE id = %s;", (order_id,))
                current = cur.fetchone()
                if not current:
                    raise HTTPException(status_code=404, detail="Orden no encontrada")

                cur.execute(
                    """
                    UPDATE service_orders
                    SET status = %s, updated_at = NOW()
                    WHERE id = %s
                    RETURNING *;
                    """,
                    (payload.status.value, order_id),
                )
                updated = cur.fetchone()
            conn.commit()
        return {"order": updated}
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Error actualizando estado: {exc}") from exc


@app.patch("/orders/{order_id}/cancel")
def cancel_order(order_id: int):
    return update_order_status_manual(order_id, StatusUpdate(status=OrderStatus.CANCELLED))
