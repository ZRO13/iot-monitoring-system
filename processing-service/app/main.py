"""
Processing Service
===================


1. SUBSCRIBER (Pub/Sub / One-Way MEP):
   Se suscribe al exchange "sensor.events" y procesa cada lectura que
   llega. Publica alertas en la cola de alertas si corresponde.
   Esta es la vía "principal" de procesamiento, fire-and-forget desde
   el punto de vista del publisher.

2. RPC SERVER (Asynchronous Request/Response):
   Escucha en processing.rpc para atender solicitudes síncronas-desde-
   la-perspectiva-del-llamador que necesitan un job_id de vuelta
   (usado por el endpoint POST /process-sync del gateway).

3. HTTP API (Polling Request/Response):
   Expone GET /jobs/{job_id} para que un cliente haga polling del
   estado de un job creado vía RPC, en vez de esperar bloqueado.

Todas las réplicas de processing-service comparten el mismo JobStore...
salvo que NO lo comparten (está en memoria, por réplica). Esto se explica
como limitación conocida en el informe: en producción sería Redis compartido.
"""
import logging
import os
from contextlib import asynccontextmanager

import asyncio
from fastapi import FastAPI, HTTPException, status

import sys
sys.path.insert(0, "/app")

from shared.models import SensorReading, JobStatus, RPCRequest, RPCResponse
from shared.messaging.pubsub import PubSubClient
from shared.messaging.rpc import RPCServer
from shared.config import settings

from app.analysis import analyze_reading
from app.job_store import job_store

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(levelname)s: %(message)s")
logger = logging.getLogger("processing-service")

INSTANCE_ID = os.getenv("HOSTNAME", "processing-unknown")

pubsub_client = PubSubClient()
rpc_server = RPCServer()

_background_tasks: list[asyncio.Task] = []


async def handle_sensor_event(payload: dict) -> None:
    """Callback del subscriber Pub/Sub: procesa cada lectura publicada por ingestion-service."""
    reading = SensorReading.model_validate(payload)
    logger.info(f"[{INSTANCE_ID}] Procesando lectura {reading.reading_id} (Pub/Sub)")

    result = await analyze_reading(reading)

    if result["alerts_generated"] > 0:
        for alert_payload in result["alerts"]:
            await pubsub_client.publish("alert.generated", alert_payload)
        logger.warning(
            f"[{INSTANCE_ID}] {result['alerts_generated']} alerta(s) generada(s) "
            f"para lectura {reading.reading_id}"
        )


async def handle_rpc_request(payload: dict) -> dict:
    """
    Callback del RPC server: atiende solicitudes de Asynchronous Request/Response.
    Crea un job, lo procesa, y retorna el resultado ya con status final —el
    cliente (gateway) recibe la respuesta completa por el canal de reply,
    pero el job también queda registrado para poder consultarse por polling
    después (GET /jobs/{id}), por ejemplo si el cliente prefiere no esperar.
    """
    rpc_request = RPCRequest.model_validate(payload)
    reading = rpc_request.reading

    job = await job_store.create(reading_id=reading.reading_id)
    logger.info(f"[{INSTANCE_ID}] Job {job.job_id} creado vía RPC para lectura {reading.reading_id}")

    await job_store.update_status(job.job_id, JobStatus.PROCESSING)

    try:
        result = await analyze_reading(reading)
        job = await job_store.update_status(job.job_id, JobStatus.DONE, result=result)

        # IMPORTANTE: la ruta RPC también debe publicar las alertas generadas,
        # igual que la ruta Pub/Sub (handle_sensor_event). Si no se hace esto,
        # una lectura que llega vía /process-sync o /process-async nunca le
        # llega a notification-service, aunque el job.result sí traiga la
        # alerta embebida para quien hizo la llamada RPC directamente.
        # Ambas rutas de entrada deben converger en el mismo Pub/Sub de salida.
        if result["alerts_generated"] > 0:
            for alert_payload in result["alerts"]:
                await pubsub_client.publish("alert.generated", alert_payload)
            logger.warning(
                f"[{INSTANCE_ID}] {result['alerts_generated']} alerta(s) generada(s) "
                f"vía RPC para lectura {reading.reading_id}, publicadas en Pub/Sub"
            )
    except Exception as exc:
        logger.error(f"[{INSTANCE_ID}] Job {job.job_id} falló: {exc}")
        job = await job_store.update_status(job.job_id, JobStatus.FAILED, error=str(exc))

    response = RPCResponse(correlation_id=rpc_request.correlation_id, job=job)
    return response.model_dump(mode="json")


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info(f"[{INSTANCE_ID}] Iniciando processing-service...")

    await pubsub_client.connect()
    await pubsub_client.subscribe(
        queue_name=f"processing.sensor_events",
        routing_keys=["sensor.*"],  # se suscribe a TODOS los tipos de sensor
        handler=handle_sensor_event,
        max_retries=settings.MAX_RETRIES,
    )

    await rpc_server.connect()
    # RPCServer.serve() registra el consumer y retorna; no bloquea.
    await rpc_server.serve(handle_rpc_request)

    logger.info(f"[{INSTANCE_ID}] processing-service listo (Pub/Sub subscriber + RPC server activos)")
    yield

    logger.info(f"[{INSTANCE_ID}] Cerrando processing-service...")
    await pubsub_client.close()


app = FastAPI(
    title="IoT Processing Service",
    description="Analiza lecturas de sensores y genera alertas. Expone polling de jobs.",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/health", tags=["infra"])
async def health():
    return {"status": "ok", "service": "processing-service", "instance": INSTANCE_ID}


@app.get("/jobs/{job_id}", tags=["polling"])
async def get_job_status(job_id: str):
    """
    Endpoint de POLLING (Unidad 1.4.1.3): el cliente consulta repetidamente
    este endpoint hasta que job.status sea "done" o "failed", en vez de
    mantener una conexión abierta esperando.

    NOTA: como el JobStore es en memoria por réplica, este endpoint solo
    encuentra el job si golpea la MISMA réplica que lo creó. Es una
    limitación documentada a propósito para la discusión en clase sobre
    estado compartido en sistemas distribuidos (por qué se necesitaría
    Redis/DB compartida en producción).
    """
    job = await job_store.get(job_id)
    if job is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=(
                f"Job {job_id} no encontrado en esta réplica ({INSTANCE_ID}). "
                "Si tienes varias réplicas de processing-service, es posible que "
                "el job se haya creado en otra instancia (ver limitaciones del proyecto)."
            ),
        )
    return job


@app.get("/jobs", tags=["polling"])
async def list_jobs(limit: int = 50):
    """Lista los jobs recientes conocidos por ESTA réplica (debug / demo)."""
    jobs = await job_store.list_recent(limit=limit)
    return {"instance": INSTANCE_ID, "count": len(jobs), "jobs": jobs}
