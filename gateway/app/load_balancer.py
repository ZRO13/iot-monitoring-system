"""
Balanceador de carga round-robin a nivel de aplicación.

En docker-compose, "ingestion-service" escalado con --scale crea varios
contenedores detrás del MISMO nombre DNS (Docker embebe su propio DNS
round-robin). Aquí implementamos un balanceo EXPLÍCITO a nivel de
aplicación resolviendo las IPs individuales, para que el estudiante vea
el mecanismo en código (Unidad 2.3: Equilibrio de carga de tareas) en
lugar de que quede oculto dentro de Docker.

Estrategia: Round-Robin simple. Se documenta en el informe cómo
extenderlo a Least-Connections o Weighted Round-Robin.
"""
import logging
import socket
from itertools import cycle

logger = logging.getLogger("load_balancer")


class RoundRobinBalancer:
    def __init__(self, service_hostname: str, port: int, refresh_targets_fn=None):
        """
        service_hostname: nombre DNS del servicio en docker-compose (ej. "ingestion-service")
        Se resuelve a TODAS las IPs asociadas (una por réplica) usando
        socket.getaddrinfo, y se rota entre ellas.
        """
        self.service_hostname = service_hostname
        self.port = port
        self._targets: list[str] = []
        self._cycle = None
        self._resolve()

    def _resolve(self) -> None:
        try:
            results = socket.getaddrinfo(self.service_hostname, self.port, proto=socket.IPPROTO_TCP)
            ips = sorted({r[4][0] for r in results})
            if ips:
                self._targets = ips
                self._cycle = cycle(self._targets)
                logger.info(
                    f"Resueltas {len(ips)} instancia(s) de '{self.service_hostname}': {ips}"
                )
            else:
                logger.warning(f"No se resolvieron IPs para '{self.service_hostname}', usando el hostname tal cual")
                self._targets = [self.service_hostname]
                self._cycle = cycle(self._targets)
        except socket.gaierror as exc:
            logger.warning(f"No se pudo resolver '{self.service_hostname}': {exc}. Usando hostname tal cual.")
            self._targets = [self.service_hostname]
            self._cycle = cycle(self._targets)

    def next_target_url(self, scheme: str = "http") -> str:
        """
        Retorna la URL base del siguiente target en la rotación.
        Re-resuelve periódicamente sería ideal en producción (aquí se
        resuelve una vez al iniciar + se puede llamar refresh() manualmente).
        """
        if self._cycle is None:
            self._resolve()
        target_ip = next(self._cycle)
        return f"{scheme}://{target_ip}:{self.port}"

    def refresh(self) -> None:
        """Vuelve a resolver el DNS (llamar periódicamente si las réplicas cambian dinámicamente)."""
        self._resolve()

    @property
    def targets(self) -> list[str]:
        return list(self._targets)
