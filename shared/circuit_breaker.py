"""
Circuit Breaker simple (sin dependencias externas) para tolerancia a fallos.

Estados clásicos del patrón:
 - CLOSED:    todo funciona normal, las llamadas pasan.
 - OPEN:      se alcanzó el umbral de fallos; se rechazan llamadas de inmediato
              (fail-fast) sin intentar la operación real, durante un tiempo de enfriamiento.
 - HALF_OPEN: pasado el tiempo de enfriamiento, se deja pasar UNA llamada de prueba.
              Si tiene éxito -> CLOSED. Si falla -> vuelve a OPEN.

Esto evita que un servicio caído (ej. RabbitMQ no disponible, o el processing-service
caído) sea golpeado con reintentos infinitos, y le da tiempo a recuperarse.
"""
import time
import logging
from enum import Enum
from typing import Callable, TypeVar, Awaitable

logger = logging.getLogger("circuit_breaker")

T = TypeVar("T")


class CircuitState(str, Enum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


class CircuitBreakerOpenError(Exception):
    """Se lanza cuando el circuito está abierto y se rechaza la llamada (fail-fast)."""
    pass


class CircuitBreaker:
    def __init__(
        self,
        name: str,
        failure_threshold: int = 5,
        reset_timeout_seconds: float = 15.0,
    ):
        self.name = name
        self.failure_threshold = failure_threshold
        self.reset_timeout_seconds = reset_timeout_seconds

        self._state = CircuitState.CLOSED
        self._failure_count = 0
        self._last_failure_time: float | None = None

    @property
    def state(self) -> CircuitState:
        # Transición automática OPEN -> HALF_OPEN cuando se cumple el timeout
        if self._state == CircuitState.OPEN and self._last_failure_time is not None:
            elapsed = time.monotonic() - self._last_failure_time
            if elapsed >= self.reset_timeout_seconds:
                logger.info(f"[{self.name}] Cooldown cumplido, pasando a HALF_OPEN")
                self._state = CircuitState.HALF_OPEN
        return self._state

    def _on_success(self) -> None:
        if self._state != CircuitState.CLOSED:
            logger.info(f"[{self.name}] Llamada exitosa en {self._state}, cerrando circuito")
        self._state = CircuitState.CLOSED
        self._failure_count = 0
        self._last_failure_time = None

    def _on_failure(self) -> None:
        self._failure_count += 1
        self._last_failure_time = time.monotonic()

        if self._state == CircuitState.HALF_OPEN:
            # Falló la llamada de prueba: reabrir inmediatamente
            logger.warning(f"[{self.name}] Fallo en HALF_OPEN, reabriendo circuito")
            self._state = CircuitState.OPEN
        elif self._failure_count >= self.failure_threshold:
            logger.warning(
                f"[{self.name}] Umbral de fallos alcanzado "
                f"({self._failure_count}/{self.failure_threshold}), abriendo circuito"
            )
            self._state = CircuitState.OPEN

    async def call(self, func: Callable[..., Awaitable[T]], *args, **kwargs) -> T:
        current_state = self.state  # evalúa transición OPEN -> HALF_OPEN si aplica

        if current_state == CircuitState.OPEN:
            raise CircuitBreakerOpenError(
                f"Circuit breaker '{self.name}' está OPEN. "
                f"Rechazando llamada (fail-fast) hasta el cooldown."
            )

        try:
            result = await func(*args, **kwargs)
        except Exception:
            self._on_failure()
            raise
        else:
            self._on_success()
            return result

    def get_metrics(self) -> dict:
        return {
            "name": self.name,
            "state": self.state.value,
            "failure_count": self._failure_count,
            "failure_threshold": self.failure_threshold,
        }
