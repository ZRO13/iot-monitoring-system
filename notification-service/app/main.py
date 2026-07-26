"""
Notification Service
=====================
Se suscribe a la routing key "alert.generated" (Pub/Sub) y expone las
alertas de dos formas:

1. GET /alerts            -> lista las últimas alertas (REST clásico)
2. GET /alerts/stream     -> Server-Sent Events (SSE), streaming en tiempo
                             real; simula el "push" hacia un dashboard/app
                             móvil sin necesidad de que el cliente haga
                             polling constante.

Este servicio demuestra el desacople total del Pub/Sub: no sabe nada del
ingestion-service ni del processing-service, solo conoce el exchange y
el routing key al que se suscribe.
"""
import asyncio
import json
import logging
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse

import sys
sys.path.insert(0, "/app")

from shared.models import Alert
from shared.messaging.pubsub import PubSubClient
from shared.config import settings

from app.alert_store import alert_store

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(levelname)s: %(message)s")
logger = logging.getLogger("notification-service")

INSTANCE_ID = os.getenv("HOSTNAME", "notification-unknown")

pubsub_client = PubSubClient()


async def handle_alert(payload: dict) -> None:
    alert = Alert.model_validate(payload)
    await alert_store.add(alert)
    logger.info(f"[{INSTANCE_ID}] Alerta recibida: [{alert.severity}] {alert.message}")


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info(f"[{INSTANCE_ID}] Iniciando notification-service...")
    await pubsub_client.connect()
    await pubsub_client.subscribe(
        queue_name="notification.alerts",
        routing_keys=["alert.generated"],
        handler=handle_alert,
        max_retries=settings.MAX_RETRIES,
    )
    logger.info(f"[{INSTANCE_ID}] Suscrito a alertas. Listo.")
    yield
    logger.info(f"[{INSTANCE_ID}] Cerrando notification-service...")
    await pubsub_client.close()


app = FastAPI(
    title="IoT Notification Service",
    description="Consume alertas vía Pub/Sub y las expone por REST y SSE.",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/health", tags=["infra"])
async def health():
    return {"status": "ok", "service": "notification-service", "instance": INSTANCE_ID}


@app.get("/alerts", tags=["alerts"])
async def list_alerts(limit: int = 50):
    alerts = await alert_store.list_recent(limit=limit)
    return {"count": len(alerts), "alerts": alerts}


@app.get("/alerts/stream", tags=["alerts"])
async def stream_alerts(request: Request):
    """
    Server-Sent Events: mantiene la conexión abierta y empuja cada alerta
    nueva en cuanto llega, sin que el cliente tenga que hacer polling.
    Prueba con: curl -N http://localhost:8003/alerts/stream
    """
    queue = alert_store.register_listener()

    async def event_generator():
        try:
            while True:
                if await request.is_disconnected():
                    break
                try:
                    alert: Alert = await asyncio.wait_for(queue.get(), timeout=15.0)
                    yield f"data: {json.dumps(alert.model_dump(mode='json'))}\n\n"
                except asyncio.TimeoutError:
                    yield ": keep-alive\n\n"  # comentario SSE para mantener viva la conexión
        finally:
            alert_store.unregister_listener(queue)

    return StreamingResponse(event_generator(), media_type="text/event-stream")
