"""
Lógica de negocio: analiza una lectura de sensor y determina si genera una
alerta. Simula "cómputo" simple (en un caso real podría ser un modelo de ML,
una agregación estadística, etc. — ver Unidad 4 del sílabo, HPC/MPI/OpenMP
serían el siguiente paso para cómputo pesado real).
"""
import asyncio
import random

from shared.config import settings
from shared.models import SensorReading, SensorType, Alert, AlertSeverity


async def analyze_reading(reading: SensorReading) -> dict:
    """
    Analiza la lectura y retorna un resultado con posibles alertas.

    Se simula latencia de cómputo variable con asyncio.sleep para que el
    proyecto demuestre de forma realista:
      - Balanceo de carga entre réplicas (unas quedan libres antes que otras)
      - Timeouts / circuit breaker cuando el "cómputo" se demora demasiado
    """
    # Simula carga de procesamiento variable (50ms - 300ms)
    await asyncio.sleep(random.uniform(0.05, 0.3))

    alerts: list[Alert] = []

    if reading.sensor_type == SensorType.TEMPERATURE and reading.value > settings.TEMP_MAX_CELSIUS:
        severity = AlertSeverity.CRITICAL if reading.value > settings.TEMP_MAX_CELSIUS + 10 else AlertSeverity.WARNING
        alerts.append(
            Alert(
                reading_id=reading.reading_id,
                sensor_id=reading.sensor_id,
                severity=severity,
                message=f"Temperatura elevada en {reading.location}: {reading.value}{reading.unit}",
                value=reading.value,
                threshold=settings.TEMP_MAX_CELSIUS,
            )
        )

    if reading.sensor_type == SensorType.HUMIDITY and reading.value > settings.HUMIDITY_MAX_PERCENT:
        alerts.append(
            Alert(
                reading_id=reading.reading_id,
                sensor_id=reading.sensor_id,
                severity=AlertSeverity.WARNING,
                message=f"Humedad elevada en {reading.location}: {reading.value}{reading.unit}",
                value=reading.value,
                threshold=settings.HUMIDITY_MAX_PERCENT,
            )
        )

    return {
        "reading_id": reading.reading_id,
        "sensor_id": reading.sensor_id,
        "analyzed": True,
        "alerts_generated": len(alerts),
        "alerts": [a.model_dump(mode="json") for a in alerts],
    }
