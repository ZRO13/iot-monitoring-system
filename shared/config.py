"""
Configuración compartida por todos los microservicios.
Se lee de variables de entorno para poder parametrizar el despliegue
en docker-compose sin tocar el código (buena práctica de 12-factor apps).
"""
import os

class Settings:
    # --- Conexión a RabbitMQ (middleware / MOM) ---
    RABBITMQ_HOST: str = os.getenv("RABBITMQ_HOST", "rabbitmq")
    RABBITMQ_PORT: int = int(os.getenv("RABBITMQ_PORT", "5672"))
    RABBITMQ_USER: str = os.getenv("RABBITMQ_USER", "guest")
    RABBITMQ_PASSWORD: str = os.getenv("RABBITMQ_PASSWORD", "guest")

    @property
    def RABBITMQ_URL(self) -> str:
        # Lógica dinámica: En local (guest) el vhost queda vacío para usar la raíz '/'.
        # En producción (CloudAMQP), el vhost debe ser idéntico al nombre de usuario.
        vhost = "" if self.RABBITMQ_USER == "guest" else self.RABBITMQ_USER
        return (
            f"amqp://{self.RABBITMQ_USER}:{self.RABBITMQ_PASSWORD}"
            f"@{self.RABBITMQ_HOST}:{self.RABBITMQ_PORT}/{vhost}"
        )

    # --- Exchanges / colas (Pub/Sub y RPC) ---
    SENSOR_EXCHANGE: str = "sensor.events"          # topic exchange para Pub/Sub
    ALERT_QUEUE: str = "alerts.queue"                 # cola de alertas ya procesadas
    RPC_QUEUE: str = "processing.rpc"                 # cola para Request/Response asíncrono
    DEAD_LETTER_EXCHANGE: str = "dead.letter"         # DLQ para mensajes fallidos
    DEAD_LETTER_QUEUE: str = "dead.letter.queue"

    # --- Tolerancia a fallos ---
    MAX_RETRIES: int = int(os.getenv("MAX_RETRIES", "3"))
    RETRY_BASE_DELAY_SECONDS: float = float(os.getenv("RETRY_BASE_DELAY_SECONDS", "0.5"))
    RPC_TIMEOUT_SECONDS: float = float(os.getenv("RPC_TIMEOUT_SECONDS", "5.0"))
    CIRCUIT_BREAKER_FAILURE_THRESHOLD: int = int(os.getenv("CB_FAILURE_THRESHOLD", "5"))
    CIRCUIT_BREAKER_RESET_TIMEOUT_SECONDS: float = float(os.getenv("CB_RESET_TIMEOUT", "15.0"))

    # --- Umbrales de negocio (para generar alertas) ---
    TEMP_MAX_CELSIUS: float = float(os.getenv("TEMP_MAX_CELSIUS", "35.0"))
    HUMIDITY_MAX_PERCENT: float = float(os.getenv("HUMIDITY_MAX_PERCENT", "85.0"))

settings = Settings()
