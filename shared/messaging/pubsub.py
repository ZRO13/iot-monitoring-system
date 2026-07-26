"""
Implementación del patrón Publish/Subscribe (MOM - Message Oriented Middleware)
usando RabbitMQ como topic exchange.


El publisher no conoce a los subscribers (desacoplamiento total).
Usamos un topic exchange con routing keys tipo "sensor.<tipo>.<severidad>"
para que cada servicio se suscriba solo a lo que le interesa.
"""
import json
import logging
from typing import Callable, Awaitable

import aio_pika
from aio_pika import ExchangeType, Message, DeliveryMode
from aio_pika.abc import AbstractRobustConnection, AbstractChannel

from shared.config import settings
from shared.retry import retry_with_backoff

logger = logging.getLogger("pubsub")


class PubSubClient:
    """
    Cliente de Publish/Subscribe sobre RabbitMQ.
    Encapsula conexión, canal, exchange y declaración de colas con DLQ.
    """

    def __init__(self):
        self._connection: AbstractRobustConnection | None = None
        self._channel: AbstractChannel | None = None
        self._exchange: aio_pika.abc.AbstractExchange | None = None

    async def connect(self) -> None:
        async def _do_connect():
            return await aio_pika.connect_robust(settings.RABBITMQ_URL)

        self._connection = await retry_with_backoff(
            _do_connect,
            max_retries=settings.MAX_RETRIES,
            base_delay_seconds=settings.RETRY_BASE_DELAY_SECONDS,
            operation_name="rabbitmq_connect",
        )
        self._channel = await self._connection.channel()
        await self._channel.set_qos(prefetch_count=10)

        # Exchange principal de Pub/Sub (topic = permite wildcards en routing key)
        self._exchange = await self._channel.declare_exchange(
            settings.SENSOR_EXCHANGE, ExchangeType.TOPIC, durable=True
        )

        # Dead Letter Exchange: a donde van los mensajes que fallan repetidamente
        await self._channel.declare_exchange(
            settings.DEAD_LETTER_EXCHANGE, ExchangeType.FANOUT, durable=True
        )
        dlq = await self._channel.declare_queue(
            settings.DEAD_LETTER_QUEUE, durable=True
        )
        dl_exchange = await self._channel.get_exchange(settings.DEAD_LETTER_EXCHANGE)
        await dlq.bind(dl_exchange)

        logger.info("Conectado a RabbitMQ y exchanges declarados (pubsub)")

    async def close(self) -> None:
        if self._connection and not self._connection.is_closed:
            await self._connection.close()

    async def publish(self, routing_key: str, payload: dict) -> None:
        """Publica un evento. No espera respuesta (fire-and-forget) -> One-Way MEP."""
        if self._exchange is None:
            raise RuntimeError("PubSubClient no conectado. Llama a connect() primero.")

        async def _do_publish():
            message = Message(
                body=json.dumps(payload, default=str).encode(),
                delivery_mode=DeliveryMode.PERSISTENT,  # sobrevive reinicio del broker
                content_type="application/json",
            )
            await self._exchange.publish(message, routing_key=routing_key)

        await retry_with_backoff(
            _do_publish,
            max_retries=settings.MAX_RETRIES,
            base_delay_seconds=settings.RETRY_BASE_DELAY_SECONDS,
            operation_name=f"publish:{routing_key}",
        )
        logger.debug(f"Publicado en '{routing_key}': {payload}")

    async def subscribe(
        self,
        queue_name: str,
        routing_keys: list[str],
        handler: Callable[[dict], Awaitable[None]],
        max_retries: int = 3,
    ) -> None:
        """
        Se suscribe a uno o más routing keys y procesa mensajes con `handler`.

        Si `handler` falla más de `max_retries` veces (contadas vía header
        x-retry-count), el mensaje se enruta a la Dead Letter Queue en vez
        de reintentarlo infinitamente (evita "poison messages" bloqueando la cola).
        """
        if self._channel is None or self._exchange is None:
            raise RuntimeError("PubSubClient no conectado. Llama a connect() primero.")

        queue = await self._channel.declare_queue(
            queue_name,
            durable=True,
            arguments={
                "x-dead-letter-exchange": settings.DEAD_LETTER_EXCHANGE,
            },
        )
        for rk in routing_keys:
            await queue.bind(self._exchange, routing_key=rk)

        async def _on_message(message: aio_pika.abc.AbstractIncomingMessage):
            retry_count = int(message.headers.get("x-retry-count", 0)) if message.headers else 0
            try:
                payload = json.loads(message.body.decode())
                await handler(payload)
                await message.ack()
            except Exception as exc:
                logger.error(f"Error procesando mensaje de '{queue_name}': {exc}")
                if retry_count < max_retries:
                    # Re-publicar con contador incrementado (retry manual a nivel de aplicación)
                    await message.nack(requeue=False)
                    new_headers = dict(message.headers or {})
                    new_headers["x-retry-count"] = retry_count + 1
                    retry_message = Message(
                        body=message.body,
                        headers=new_headers,
                        delivery_mode=DeliveryMode.PERSISTENT,
                    )
                    await self._exchange.publish(
                        retry_message, routing_key=message.routing_key
                    )
                else:
                    logger.error(
                        f"Mensaje agotó {max_retries} reintentos, enviando a DLQ"
                    )
                    await message.nack(requeue=False)  # el binding con DLX lo manda a la DLQ

        await queue.consume(_on_message)
        logger.info(
            f"Suscrito a cola '{queue_name}' con routing keys {routing_keys}"
        )
