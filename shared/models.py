"""
Modelos de datos compartidos entre microservicios (contrato de mensajería).
Usar los mismos modelos Pydantic en ambos lados de la comunicación evita
errores de serialización/deserialización entre servicios.
"""
from datetime import datetime, timezone
from enum import Enum
from typing import Optional
from uuid import uuid4

from pydantic import BaseModel, Field


class SensorType(str, Enum):
    TEMPERATURE = "temperature"
    HUMIDITY = "humidity"
    PRESSURE = "pressure"
    MOTION = "motion"


class SensorReading(BaseModel):
    """Lectura cruda enviada por un dispositivo IoT hacia el gateway."""
    reading_id: str = Field(default_factory=lambda: str(uuid4()))
    sensor_id: str
    sensor_type: SensorType
    value: float
    unit: str
    location: str
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class JobStatus(str, Enum):
    QUEUED = "queued"
    PROCESSING = "processing"
    DONE = "done"
    FAILED = "failed"


class ProcessingJob(BaseModel):
    """
    Representa el estado de un procesamiento asíncrono.
    Se usa tanto para el patrón Polling Request/Response (endpoint /jobs/{id})
    como para el patrón Asynchronous Request/Response (RPC vía RabbitMQ).
    """
    job_id: str = Field(default_factory=lambda: str(uuid4()))
    reading_id: str
    status: JobStatus = JobStatus.QUEUED
    result: Optional[dict] = None
    error: Optional[str] = None
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    updated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class AlertSeverity(str, Enum):
    INFO = "info"
    WARNING = "warning"
    CRITICAL = "critical"


class Alert(BaseModel):
    """Alerta generada por processing-service cuando una lectura excede umbrales."""
    alert_id: str = Field(default_factory=lambda: str(uuid4()))
    reading_id: str
    sensor_id: str
    severity: AlertSeverity
    message: str
    value: float
    threshold: float
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class RPCRequest(BaseModel):
    """Envoltura para el patrón Asynchronous Request/Response sobre RabbitMQ."""
    correlation_id: str = Field(default_factory=lambda: str(uuid4()))
    reading: SensorReading


class RPCResponse(BaseModel):
    correlation_id: str
    job: ProcessingJob
