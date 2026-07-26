"""
Ingestion Service
=================
Punto de entrada de las lecturas de sensores IoT. Responsabilidades:

1. Exponer POST /readings -> recibe una lectura y la PUBLICA en el
   topic exchange de RabbitMQ (patrón Publish/Subscribe / One-Way MEP).
   El ingestion-service NO espera a que nadie procese la lectura: solo
   confirma que fue aceptada y encolada. Esto desacopla la velocidad de
   ingesta de la velocidad de procesamiento (importante con muchos sensores).

2. Exponer GET /health -> health check para el balanceador / orquestador.

Varias réplicas de este servicio pueden correr detrás del gateway/balanceador
(ver docker-compose, servicio "ingestion-service" escalado con --scale).
"""
import logging
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, status
from fastapi.responses import JSONResponse

import sys
sys.path.insert(0, "/app")  # permite importar el paquete `shared` montado en el contenedor

from shared.models import SensorReading
from shared.messaging.pubsub import PubSubClient
from shared.config import settings

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(levelname)s: %(message)s")
logger = logging.getLogger("ingestion-service")

INSTANCE_ID = os.getenv("HOSTNAME", "ingestion-unknown")

pubsub_client = PubSubClient()


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info(f"[{INSTANCE_ID}] Iniciando ingestion-service, conectando a RabbitMQ...")
    await pubsub_client.connect()
    logger.info(f"[{INSTANCE_ID}] Conectado. Listo para recibir lecturas.")
    yield
    logger.info(f"[{INSTANCE_ID}] Cerrando conexión a RabbitMQ...")
    await pubsub_client.close()


app = FastAPI(
    title="IoT Ingestion Service",
    description="Servicio de ingesta de lecturas de sensores IoT. Publica eventos vía RabbitMQ (Pub/Sub).",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/health", tags=["infra"])
async def health():
    """Health check usado por el balanceador de carga / orquestador (docker-compose healthcheck)."""
    return {"status": "ok", "service": "ingestion-service", "instance": INSTANCE_ID}


@app.post("/readings", status_code=status.HTTP_202_ACCEPTED, tags=["ingestion"])
async def submit_reading(reading: SensorReading):
    """
    Recibe una lectura de sensor y la publica en el exchange de eventos.

    Routing key generada: "sensor.<tipo>" (ej: "sensor.temperature")
    -> permite que los subscribers (processing-service) se suscriban
       solo a los tipos de sensor que les interesan, sin acoplarse
       al ingestion-service.

    Respuesta 202 Accepted (no 200/201): comunica explícitamente que la
    petición fue aceptada para procesamiento asíncrono, no que ya se
    procesó (semántica correcta de Publish/Subscribe).
    """
    routing_key = f"sensor.{reading.sensor_type.value}"

    try:
        await pubsub_client.publish(routing_key, reading.model_dump(mode="json"))
    except Exception as exc:
        logger.error(f"No se pudo publicar la lectura {reading.reading_id}: {exc}")
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="No se pudo encolar la lectura. El broker de mensajería no está disponible.",
        )

    logger.info(f"[{INSTANCE_ID}] Lectura {reading.reading_id} publicada en '{routing_key}'")
    return {
        "reading_id": reading.reading_id,
        "status": "accepted",
        "routing_key": routing_key,
        "handled_by_instance": INSTANCE_ID,
    }


@app.post("/readings/batch", status_code=status.HTTP_202_ACCEPTED, tags=["ingestion"])
async def submit_readings_batch(readings: list[SensorReading]):
    """Ingesta en lote: útil para simular ráfagas de muchos sensores a la vez (prueba de carga)."""
    accepted = []
    failed = []
    for reading in readings:
        routing_key = f"sensor.{reading.sensor_type.value}"
        try:
            await pubsub_client.publish(routing_key, reading.model_dump(mode="json"))
            accepted.append(reading.reading_id)
        except Exception as exc:
            logger.error(f"Fallo publicando {reading.reading_id}: {exc}")
            failed.append(reading.reading_id)

    return JSONResponse(
        status_code=status.HTTP_202_ACCEPTED,
        content={
            "accepted_count": len(accepted),
            "failed_count": len(failed),
            "accepted": accepted,
            "failed": failed,
            "handled_by_instance": INSTANCE_ID,
        },
    )
