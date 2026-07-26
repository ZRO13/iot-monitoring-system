"""
API Gateway
============
Único punto de entrada público del sistema. Concentra:

1. SYNCHRONOUS REQUEST/RESPONSE (Unidad 1.4.1.1):
   POST /api/readings -> hace proxy HTTP directo hacia una réplica de
   ingestion-service (elegida por el balanceador round-robin), con
   TIMEOUT explícito. El cliente espera bloqueado la respuesta HTTP,
   igual que una llamada REST tradicional.

2. ASYNCHRONOUS REQUEST/RESPONSE (Unidad 1.4.1.2):
   POST /api/readings/process-sync -> usa RPCClient (correlation_id +
   reply queue sobre RabbitMQ) para pedirle a processing-service que
   procese la lectura YA, protegido con CIRCUIT BREAKER. Si el circuito
   está abierto, falla rápido (503) sin ni intentar la llamada.

3. POLLING REQUEST/RESPONSE (Unidad 1.4.1.3):
   POST /api/readings/process-async crea el job y responde con
   202 + job_id inmediatamente; el cliente hace GET
   /api/jobs/{job_id} repetidamente (proxied hacia processing-service)
   hasta ver status "done".

4. Proxy de BALANCEO DE CARGA explícito (Unidad 2.3) hacia las réplicas
   de ingestion-service usando RoundRobinBalancer.

Esto le da al gateway un rol de "fachada" (Facade) que oculta la
complejidad de los MEPs al cliente externo, quien solo ve HTTP/REST.
"""
import logging
import os
import uuid
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, HTTPException, status

import sys
sys.path.insert(0, "/app")

from shared.models import SensorReading, RPCRequest
from shared.messaging.rpc import RPCClient, RPCTimeoutError
from shared.circuit_breaker import CircuitBreakerOpenError
from shared.config import settings

from app.load_balancer import RoundRobinBalancer

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(levelname)s: %(message)s")
logger = logging.getLogger("gateway")

INSTANCE_ID = os.getenv("HOSTNAME", "gateway-unknown")

INGESTION_SERVICE_HOST = os.getenv("INGESTION_SERVICE_HOST", "ingestion-service")
INGESTION_SERVICE_PORT = int(os.getenv("INGESTION_SERVICE_PORT", "8000"))
PROCESSING_SERVICE_HOST = os.getenv("PROCESSING_SERVICE_HOST", "processing-service")
PROCESSING_SERVICE_PORT = int(os.getenv("PROCESSING_SERVICE_PORT", "8000"))

HTTP_TIMEOUT_SECONDS = float(os.getenv("HTTP_PROXY_TIMEOUT_SECONDS", "5.0"))

rpc_client = RPCClient()
ingestion_balancer = RoundRobinBalancer(INGESTION_SERVICE_HOST, INGESTION_SERVICE_PORT)
processing_balancer = RoundRobinBalancer(PROCESSING_SERVICE_HOST, PROCESSING_SERVICE_PORT)

http_client: httpx.AsyncClient | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global http_client
    logger.info(f"[{INSTANCE_ID}] Iniciando gateway...")
    http_client = httpx.AsyncClient(timeout=HTTP_TIMEOUT_SECONDS)
    await rpc_client.connect()
    logger.info(f"[{INSTANCE_ID}] Gateway listo.")
    yield
    logger.info(f"[{INSTANCE_ID}] Cerrando gateway...")
    await http_client.aclose()
    await rpc_client.close()


app = FastAPI(
    title="IoT Monitoring Gateway",
    description=(
        "Punto de entrada único del sistema de monitoreo IoT distribuido. "
        "Expone los 4 Message Exchange Patterns vistos en clase: "
        "Synchronous Request/Response, Asynchronous Request/Response, "
        "Polling Request/Response y Publish/Subscribe (indirectamente, "
        "vía notification-service)."
    ),
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/health", tags=["infra"])
async def health():
    return {
        "status": "ok",
        "service": "gateway",
        "instance": INSTANCE_ID,
        "ingestion_targets": ingestion_balancer.targets,
        "processing_targets": processing_balancer.targets,
    }


@app.get("/api/circuit-breaker/status", tags=["infra"])
async def circuit_breaker_status():
    """Expone el estado del circuit breaker del RPC client (para demo/monitoreo)."""
    return rpc_client.circuit_breaker.get_metrics()


# ---------------------------------------------------------------------------
# 1. SYNCHRONOUS REQUEST/RESPONSE — proxy HTTP directo con balanceo de carga
# ---------------------------------------------------------------------------
@app.post("/api/readings", status_code=status.HTTP_202_ACCEPTED, tags=["synchronous-request-response"])
async def submit_reading_sync(reading: SensorReading):
    """
    Reenvía la lectura por HTTP directo a una réplica de ingestion-service
    (round-robin). El cliente queda bloqueado esperando la respuesta HTTP:
    este es el patrón Synchronous Request/Response clásico.
    """
    target_url = ingestion_balancer.next_target_url()
    logger.info(f"[{INSTANCE_ID}] Enrutando lectura {reading.reading_id} -> {target_url}")

    try:
        response = await http_client.post(
            f"{target_url}/readings", json=reading.model_dump(mode="json")
        )
        response.raise_for_status()
        return response.json()
    except httpx.TimeoutException:
        raise HTTPException(
            status_code=status.HTTP_504_GATEWAY_TIMEOUT,
            detail=f"Timeout de {HTTP_TIMEOUT_SECONDS}s esperando a ingestion-service ({target_url})",
        )
    except httpx.HTTPStatusError as exc:
        raise HTTPException(status_code=exc.response.status_code, detail=exc.response.text)
    except httpx.RequestError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"No se pudo contactar a ingestion-service ({target_url}): {exc}",
        )


# ---------------------------------------------------------------------------
# 2. ASYNCHRONOUS REQUEST/RESPONSE — RPC sobre RabbitMQ + circuit breaker
# ---------------------------------------------------------------------------
@app.post("/api/readings/process-sync", tags=["asynchronous-request-response"])
async def process_reading_via_rpc(reading: SensorReading):
    """
    Pide a processing-service que procese la lectura YA, vía RPC sobre
    RabbitMQ (no HTTP directo). Protegido con circuit breaker: si
    processing-service ha estado fallando, esta llamada falla RÁPIDO
    (fail-fast) en vez de esperar el timeout completo cada vez.
    """
    rpc_request = RPCRequest(reading=reading)

    try:
        response_payload = await rpc_client.call(
            routing_key=settings.RPC_QUEUE, payload=rpc_request.model_dump(mode="json")
        )
        return response_payload
    except CircuitBreakerOpenError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Circuit breaker abierto: processing-service no disponible temporalmente. {exc}",
        )
    except RPCTimeoutError as exc:
        raise HTTPException(status_code=status.HTTP_504_GATEWAY_TIMEOUT, detail=str(exc))


# ---------------------------------------------------------------------------
# 3. POLLING REQUEST/RESPONSE — crea job y el cliente hace polling después
# ---------------------------------------------------------------------------
@app.post("/api/readings/process-async", status_code=status.HTTP_202_ACCEPTED, tags=["polling-request-response"])
async def process_reading_async(reading: SensorReading):
    """
    Igual que process-sync pero pensado para que el CLIENTE no espere:
    dispara el RPC en background (no lo await-ea completo aquí) y devuelve
    de inmediato un job_id "provisional" para que el cliente empiece a
    hacer polling en paralelo. En este proyecto académico simplificamos
    haciendo el RPC igual, pero el punto pedagógico es el contrato HTTP:
    202 + Location apuntando al recurso de polling.
    """
    rpc_request = RPCRequest(reading=reading)

    try:
        response_payload = await rpc_client.call(
            routing_key=settings.RPC_QUEUE, payload=rpc_request.model_dump(mode="json")
        )
        job = response_payload["job"]
        return {
            "message": "Lectura encolada para procesamiento. Use GET /api/jobs/{job_id} para consultar el estado.",
            "job_id": job["job_id"],
            "status": job["status"],
        }
    except CircuitBreakerOpenError as exc:
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=str(exc))
    except RPCTimeoutError as exc:
        raise HTTPException(status_code=status.HTTP_504_GATEWAY_TIMEOUT, detail=str(exc))


@app.get("/api/jobs/{job_id}", tags=["polling-request-response"])
async def poll_job_status(job_id: str):
    """
    Proxy HTTP hacia processing-service para consultar el estado del job.
    El cliente externo llama a ESTE endpoint repetidamente (polling) hasta
    ver status "done" o "failed".
    """
    target_url = processing_balancer.next_target_url()
    try:
        response = await http_client.get(f"{target_url}/jobs/{job_id}")
        if response.status_code == status.HTTP_404_NOT_FOUND:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=(
                    f"Job no encontrado en la réplica consultada ({target_url}). "
                    "Recuerda: el job store es en memoria por réplica (ver limitaciones)."
                ),
            )
        response.raise_for_status()
        return response.json()
    except httpx.RequestError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"No se pudo contactar a processing-service ({target_url}): {exc}",
        )
