"""
Simulador de sensores IoT: envía lecturas al gateway usando los 3 MEPs
disponibles (sync, RPC-sync, polling), para poder probar/demostrar el
sistema completo sin hardware real.

Uso:
    python scripts/simulate_sensors.py --mode sync --count 20
    python scripts/simulate_sensors.py --mode rpc --count 10
    python scripts/simulate_sensors.py --mode polling --count 5
    python scripts/simulate_sensors.py --mode all --count 10

Requiere: pip install httpx
"""
import argparse
import asyncio
import random
import time

import httpx

GATEWAY_URL = "http://localhost:8000"

LOCATIONS = ["Bodega A", "Bodega B", "Sala de servidores", "Invernadero 1", "Oficina Central"]
SENSOR_TYPES = [
    ("temperature", "°C", 15, 45),   # (tipo, unidad, min, max) - max alto a propósito para disparar alertas
    ("humidity", "%", 30, 95),
    ("pressure", "hPa", 990, 1030),
]


def random_reading() -> dict:
    sensor_type, unit, low, high = random.choice(SENSOR_TYPES)
    return {
        "sensor_id": f"sensor-{random.randint(1, 15):03d}",
        "sensor_type": sensor_type,
        "value": round(random.uniform(low, high), 2),
        "unit": unit,
        "location": random.choice(LOCATIONS),
    }


async def send_sync(client: httpx.AsyncClient, n: int) -> None:
    print(f"\n=== Enviando {n} lecturas vía Synchronous Request/Response (POST /api/readings) ===")
    for i in range(n):
        reading = random_reading()
        resp = await client.post(f"{GATEWAY_URL}/api/readings", json=reading)
        print(f"  [{i+1}/{n}] {resp.status_code} - {reading['sensor_type']}={reading['value']}{reading['unit']} -> {resp.json()}")


async def send_rpc(client: httpx.AsyncClient, n: int) -> None:
    print(f"\n=== Enviando {n} lecturas vía Asynchronous Request/Response (RPC, POST /api/readings/process-sync) ===")
    for i in range(n):
        reading = random_reading()
        start = time.monotonic()
        resp = await client.post(f"{GATEWAY_URL}/api/readings/process-sync", json={"reading": reading} if False else _wrap(reading))
        elapsed = time.monotonic() - start
        print(f"  [{i+1}/{n}] {resp.status_code} en {elapsed:.2f}s - {reading['sensor_type']}={reading['value']} -> alerts={resp.json().get('job', {}).get('result', {}).get('alerts_generated', '?')}")


def _wrap(reading: dict) -> dict:
    # El endpoint /process-sync espera un SensorReading plano (RPCRequest se arma en el gateway)
    return reading


async def send_polling(client: httpx.AsyncClient, n: int) -> None:
    print(f"\n=== Enviando {n} lecturas vía Polling Request/Response (POST /api/readings/process-async + GET /api/jobs/{{id}}) ===")
    for i in range(n):
        reading = random_reading()
        resp = await client.post(f"{GATEWAY_URL}/api/readings/process-async", json=reading)
        data = resp.json()
        job_id = data.get("job_id")
        print(f"  [{i+1}/{n}] Job creado: {job_id} (status inicial: {data.get('status')})")

        if job_id:
            for attempt in range(5):
                await asyncio.sleep(0.5)
                poll_resp = await client.get(f"{GATEWAY_URL}/api/jobs/{job_id}")
                if poll_resp.status_code == 200:
                    job = poll_resp.json()
                    print(f"      polling intento {attempt+1}: status={job['status']}")
                    if job["status"] in ("done", "failed"):
                        break
                else:
                    print(f"      polling intento {attempt+1}: {poll_resp.status_code} - {poll_resp.text[:100]}")


async def main():
    parser = argparse.ArgumentParser(description="Simulador de sensores IoT")
    parser.add_argument("--mode", choices=["sync", "rpc", "polling", "all"], default="all")
    parser.add_argument("--count", type=int, default=10)
    args = parser.parse_args()

    async with httpx.AsyncClient(timeout=10.0) as client:
        if args.mode in ("sync", "all"):
            await send_sync(client, args.count)
        if args.mode in ("rpc", "all"):
            await send_rpc(client, args.count)
        if args.mode in ("polling", "all"):
            await send_polling(client, args.count)

    print("\nRevisa las alertas generadas en: curl http://localhost:8003/alerts")
    print("O en tiempo real (SSE): curl -N http://localhost:8003/alerts/stream")


if __name__ == "__main__":
    asyncio.run(main())
