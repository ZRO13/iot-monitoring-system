"""
Implementación del patrón Asynchronous Request/Response (Unidad 1.4.1.2)
usando RabbitMQ RPC clásico: correlation_id + reply-to queue exclusiva.

Diferencia clave con Synchronous Request/Response (HTTP directo en el gateway):
 - El cliente NO bloquea un hilo/conexión esperando; awaitea una future que se
   resuelve cuando llega la respuesta en la cola de reply.
 - Hay un timeout explícito (RPC_TIMEOUT_SECONDS) + circuit breaker, así que
   si el processing-service está caído, el gateway falla rápido en vez de
   colgarse indefinidamente.
"""
import asyncio
import json
import logging
from uuid import uuid4

import aio_pika
from aio_pika import Message, DeliveryMode
from aio_pika.abc import AbstractRobustConnection, AbstractChannel

from shared.config import settings
from shared.circuit_breaker import CircuitBreaker, CircuitBreakerOpenError
from shared.retry import retry_with_backoff

logger = logging.getLogger("rpc")


class RPCTimeoutError(Exception):
    """El servidor RPC no respondió dentro de RPC_TIMEOUT_SECONDS."""
    pass


class RPCClient:
    """
    Lado cliente del patrón RPC. Usado por el gateway para pedirle al
    processing-service que procese una lectura, de forma asíncrona pero
    con semántica de "espero una respuesta" (a diferencia de Pub/Sub puro).
    """

    def __init__(self):
        self._connection: AbstractRobustConnection | None = None
        self._channel: AbstractChannel | None = None
        self._callback_queue: aio_pika.abc.AbstractQueue | None = None
        self._futures: dict[str, asyncio.Future] = {}
        self.circuit_breaker = CircuitBreaker(
            name="rpc_client",
            failure_threshold=settings.CIRCUIT_BREAKER_FAILURE_THRESHOLD,
            reset_timeout_seconds=settings.CIRCUIT_BREAKER_RESET_TIMEOUT_SECONDS,
        )

    async def connect(self) -> None:
        async def _do_connect():
            return await aio_pika.connect_robust(settings.RABBITMQ_URL)

        self._connection = await retry_with_backoff(
            _do_connect,
            max_retries=settings.MAX_RETRIES,
            base_delay_seconds=settings.RETRY_BASE_DELAY_SECONDS,
            operation_name="rpc_connect",
        )
        self._channel = await self._connection.channel()

        # Cola exclusiva y auto-generada solo para las respuestas de ESTE cliente
        self._callback_queue = await self._channel.declare_queue(exclusive=True)
        await self._callback_queue.consume(self._on_response, no_ack=True)
        logger.info("RPCClient conectado, callback queue lista")

    async def close(self) -> None:
        if self._connection and not self._connection.is_closed:
            await self._connection.close()

    async def _on_response(self, message: aio_pika.abc.AbstractIncomingMessage) -> None:
        correlation_id = message.correlation_id
        future = self._futures.pop(correlation_id, None)
        if future and not future.done():
            future.set_result(json.loads(message.body.decode()))

    async def call(self, routing_key: str, payload: dict) -> dict:
        """
        Envía una solicitud RPC y espera la respuesta, protegido por
        circuit breaker + timeout. Lanza CircuitBreakerOpenError si el
        circuito está abierto (fail-fast), o RPCTimeoutError si no hay
        respuesta a tiempo.
        """
        return await self.circuit_breaker.call(self._call_with_timeout, routing_key, payload)

    async def _call_with_timeout(self, routing_key: str, payload: dict) -> dict:
        if self._channel is None or self._callback_queue is None:
            raise RuntimeError("RPCClient no conectado. Llama a connect() primero.")

        correlation_id = str(uuid4())
        future = asyncio.get_event_loop().create_future()
        self._futures[correlation_id] = future

        message = Message(
            body=json.dumps(payload, default=str).encode(),
            content_type="application/json",
            correlation_id=correlation_id,
            reply_to=self._callback_queue.name,
            delivery_mode=DeliveryMode.PERSISTENT,
        )

        await self._channel.default_exchange.publish(message, routing_key=routing_key)

        try:
            return await asyncio.wait_for(future, timeout=settings.RPC_TIMEOUT_SECONDS)
        except asyncio.TimeoutError:
            self._futures.pop(correlation_id, None)
            raise RPCTimeoutError(
                f"Timeout de {settings.RPC_TIMEOUT_SECONDS}s esperando respuesta RPC "
                f"en '{routing_key}' (correlation_id={correlation_id})"
            )


class RPCServer:
    """
    Lado servidor del patrón RPC. Usado por processing-service: consume
    de una cola de trabajo (RPC_QUEUE) y responde a la reply_to queue
    del cliente usando el mismo correlation_id.
    """

    def __init__(self, queue_name: str = settings.RPC_QUEUE):
        self.queue_name = queue_name
        self._connection: AbstractRobustConnection | None = None
        self._channel: AbstractChannel | None = None

    async def connect(self) -> None:
        async def _do_connect():
            return await aio_pika.connect_robust(settings.RABBITMQ_URL)

        self._connection = await retry_with_backoff(
            _do_connect,
            max_retries=settings.MAX_RETRIES,
            base_delay_seconds=settings.RETRY_BASE_DELAY_SECONDS,
            operation_name="rpc_server_connect",
        )
        self._channel = await self._connection.channel()
        await self._channel.set_qos(prefetch_count=1)  # 1 mensaje a la vez -> soporta balanceo de carga entre réplicas

    async def serve(self, handler) -> None:
        """
        `handler(payload: dict) -> dict` procesa la solicitud y retorna la respuesta.
        Múltiples réplicas de este servidor pueden competir por la misma cola
        (competing consumers pattern) -> balanceo de carga automático de RabbitMQ.
        """
        if self._channel is None:
            raise RuntimeError("RPCServer no conectado. Llama a connect() primero.")

        queue = await self._channel.declare_queue(self.queue_name, durable=True)

        async def _on_request(message: aio_pika.abc.AbstractIncomingMessage):
            async with message.process(ignore_processed=True):
                payload = json.loads(message.body.decode())
                try:
                    response = await handler(payload)
                except Exception as exc:
                    logger.error(f"Error en handler RPC: {exc}")
                    response = {"error": str(exc)}

                if message.reply_to:
                    await self._channel.default_exchange.publish(
                        Message(
                            body=json.dumps(response, default=str).encode(),
                            correlation_id=message.correlation_id,
                        ),
                        routing_key=message.reply_to,
                    )

        await queue.consume(_on_request)
        logger.info(f"RPCServer escuchando en cola '{self.queue_name}'")
