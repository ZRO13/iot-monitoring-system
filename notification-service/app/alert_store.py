"""
Almacén en memoria de las últimas alertas recibidas, para exponerlas vía
HTTP. También mantiene un conjunto de "listeners" (colas asyncio) para
poder hacer streaming en tiempo real por Server-Sent Events (SSE).
"""
import asyncio

from shared.models import Alert

MAX_ALERTS = 200


class AlertStore:
    def __init__(self):
        self._alerts: list[Alert] = []
        self._lock = asyncio.Lock()
        self._listeners: list[asyncio.Queue] = []

    async def add(self, alert: Alert) -> None:
        async with self._lock:
            self._alerts.insert(0, alert)
            self._alerts = self._alerts[:MAX_ALERTS]
            # Notifica a todos los streams SSE activos (broadcast in-process)
            for queue in self._listeners:
                queue.put_nowait(alert)

    async def list_recent(self, limit: int = 50) -> list[Alert]:
        async with self._lock:
            return self._alerts[:limit]

    def register_listener(self) -> asyncio.Queue:
        queue: asyncio.Queue = asyncio.Queue()
        self._listeners.append(queue)
        return queue

    def unregister_listener(self, queue: asyncio.Queue) -> None:
        if queue in self._listeners:
            self._listeners.remove(queue)


alert_store = AlertStore()
