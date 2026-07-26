"""
Reintentos con backoff exponencial para llamadas propensas a fallo transitorio
(ej. publicar en RabbitMQ mientras el broker se está reiniciando).

No usamos librerías externas (tenacity, etc.) a propósito: el objetivo del
proyecto es que el estudiante entienda el mecanismo, no solo importarlo.
"""
import asyncio
import logging
from typing import Callable, TypeVar, Awaitable

logger = logging.getLogger("retry")

T = TypeVar("T")


class RetryExhaustedError(Exception):
    """Se lanza cuando se agotaron todos los reintentos sin éxito."""
    def __init__(self, attempts: int, last_error: Exception):
        self.attempts = attempts
        self.last_error = last_error
        super().__init__(
            f"Se agotaron los {attempts} reintentos. Último error: {last_error!r}"
        )


async def retry_with_backoff(
    func: Callable[..., Awaitable[T]],
    *args,
    max_retries: int = 3,
    base_delay_seconds: float = 0.5,
    max_delay_seconds: float = 10.0,
    retryable_exceptions: tuple[type[Exception], ...] = (Exception,),
    operation_name: str = "operation",
    **kwargs,
) -> T:
    """
    Ejecuta `func` reintentando con backoff exponencial: delay = base * 2^intento.

    Ejemplo con base_delay=0.5: 0.5s, 1s, 2s, 4s...
    """
    last_error: Exception | None = None

    for attempt in range(1, max_retries + 1):
        try:
            return await func(*args, **kwargs)
        except retryable_exceptions as exc:
            last_error = exc
            if attempt == max_retries:
                logger.error(
                    f"[{operation_name}] Intento {attempt}/{max_retries} falló. "
                    f"Reintentos agotados. Error: {exc}"
                )
                break

            delay = min(base_delay_seconds * (2 ** (attempt - 1)), max_delay_seconds)
            logger.warning(
                f"[{operation_name}] Intento {attempt}/{max_retries} falló "
                f"({exc}). Reintentando en {delay:.2f}s..."
            )
            await asyncio.sleep(delay)

    raise RetryExhaustedError(attempts=max_retries, last_error=last_error)
