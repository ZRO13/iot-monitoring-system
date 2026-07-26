

# Sistema de Monitoreo IoT Distribuido

**Stack:** Python + FastAPI + RabbitMQ + Docker Compose

## Descripción del Proyecto

Un sistema de monitoreo de sensores IoT (temperatura, humedad, presión) construido bajo una **arquitectura de microservicios distribuidos**. Los servicios se comunican entre sí utilizando cuatro patrones de intercambio de mensajes (*Message Exchange Patterns*), e implementan mecanismos robustos de tolerancia a fallos y balanceo de carga para garantizar la resiliencia del sistema.
```markdown

                     ┌─────────────┐
   Cliente/Sensor ──▶│   GATEWAY   │  (único punto de entrada, puerto 8000)
                     └──────┬──────┘
                            │
        ┌───────────────────┼───────────────────┐
        │ HTTP proxy        │ RPC (RabbitMQ)    │
        │ (round-robin)     │ + circuit breaker │
        ▼                   ▼                    
┌───────────────┐    ┌─────────────────┐
│   INGESTION   │    │   PROCESSING    │◀────────┐
│ (2 réplicas)  │    │  (3 réplicas)   │         │
└───────┬────────┘    └────────┬────────┘         │
        │ publica              │ publica          │ compiten por
        │ sensor.*             │ alert.generated  │ la misma cola
        ▼                      ▼                  │ (competing
   ┌─────────────────────────────────┐            │  consumers)
   │           RABBITMQ              │────────────┘
   │  (topic exchange + DLQ)         │
   └────────────┬────────────────────┘
                │ suscrito a alert.generated
                ▼
        ┌─────────────────┐
        │  NOTIFICATION   │  (REST + Server-Sent Events)
        └─────────────────┘

```

## Despliegue Local

Para levantar toda la infraestructura del proyecto de forma local:

```bash
docker compose up --build

```

Este comando orquesta y levanta los siguientes componentes:

* **RabbitMQ** (incluye UI de administración).
* **Ingestion Service** (2 réplicas).
* **Processing Service** (3 réplicas).
* **Notification Service** (1 réplica).
* **API Gateway**.

Por motivos de seguridad y diseño de red, únicamente el **Gateway** (puerto `8000`) y el **Notification Service** (puerto `8003`) quedan expuestos al host. El resto de los microservicios se comunican exclusivamente a través de la red interna `iot-network`.

* **Gateway (API pública):** [http://localhost:8000/docs](http://localhost:8000/docs) (Swagger interactivo)
* **Notification (Alertas):** [http://localhost:8003/alerts](http://localhost:8003/alerts)
* **RabbitMQ Management UI:** [http://localhost:15672](http://localhost:15672) (Usuario/Contraseña: `guest`/`guest`)

## Simulación y Pruebas

Una vez que el sistema esté corriendo, puedes simular tráfico de sensores instalando las dependencias y ejecutando el script proporcionado:

```bash
pip install httpx
python scripts/simulate_sensors.py --mode all --count 10

```

Este script envía lecturas simuladas utilizando los 3 flujos de entrada disponibles (síncrono, RPC síncrono y *polling* asíncrono) y, al finalizar, indica cómo consultar las alertas generadas.

También puedes probar manualmente cada patrón de comunicación con `curl`:

```bash
# 1. Synchronous Request/Response
curl -X POST http://localhost:8000/api/readings \
  -H "Content-Type: application/json" \
  -d '{"sensor_id":"s1","sensor_type":"temperature","value":22.5,"unit":"°C","location":"Bodega A"}'

# 2. Asynchronous Request/Response (RPC)
curl -X POST http://localhost:8000/api/readings/process-sync \
  -H "Content-Type: application/json" \
  -d '{"sensor_id":"s2","sensor_type":"temperature","value":48.0,"unit":"°C","location":"Sala de servidores"}'

# 3. Polling Request/Response (utiliza el job_id retornado en la respuesta)
curl -X POST http://localhost:8000/api/readings/process-async \
  -H "Content-Type: application/json" \
  -d '{"sensor_id":"s3","sensor_type":"humidity","value":90.0,"unit":"%","location":"Invernadero 1"}'

curl http://localhost:8000/api/jobs/{job_id}

# 4. Publish/Subscribe (indirecto): Consulta las alertas generadas
curl http://localhost:8003/alerts
curl -N http://localhost:8003/alerts/stream   # Tiempo real vía Server-Sent Events (SSE)

```

## Patrones Arquitectónicos Implementados

El proyecto implementa múltiples patrones de diseño de sistemas distribuidos. A continuación se detalla su ubicación en el código fuente:

| Patrón Arquitectónico | Archivo | Funcionalidad |
| --- | --- | --- |
| **Synchronous Request/Response** | `gateway/app/main.py` → `submit_reading_sync` | Proxy HTTP directo con *timeout*, operación bloqueante. |
| **Asynchronous Request/Response** | `shared/messaging/rpc.py` (`RPCClient`, `RPCServer`) | *Correlation ID* + *Reply Queue* exclusiva sobre RabbitMQ. |
| **Polling Request/Response** | `processing-service/app/job_store.py` + `GET /jobs/{id}` | El cliente consulta repetidamente el estado de un trabajo asíncrono. |
| **Publish/Subscribe (MOM)** | `shared/messaging/pubsub.py` | *Topic exchange*, asegurando un desacoplamiento total entre publicador y suscriptor. |
| **Balanceo de Carga (API)** | `gateway/app/load_balancer.py` (`RoundRobinBalancer`) | *Round-robin* explícito resolviendo IPs de las réplicas internas. |
| **Balanceo de Carga (Broker)** | `docker-compose.yml` (`replicas: 3` en processing-service) | *Competing consumers*: RabbitMQ distribuye de forma equitativa los mensajes entre las réplicas de los *workers*. |
| **Circuit Breaker** | `shared/circuit_breaker.py` | Gestión de estados transitorios (CLOSED, OPEN, HALF_OPEN) para implementar *fail-fast*. |
| **Reintentos con Backoff** | `shared/retry.py` | *Backoff* exponencial en conexiones y publicación de mensajes. |
| **Dead Letter Queue (DLQ)** | `shared/messaging/pubsub.py` (`subscribe`) | Enrutamiento de mensajes que superan el límite de fallos hacia una `dead.letter.queue` para auditoría. |
| **Timeouts** | `shared/messaging/rpc.py` (`RPC_TIMEOUT_SECONDS`) | Manejo de tiempos de espera mediante `asyncio.wait_for` en las llamadas RPC. |
| **Middleware / MOM** | RabbitMQ (`docker-compose.yml`) | Configuración de intercambios (*exchanges*) por temas y colas con persistencia. |
| **Serialización de Datos** | `shared/models.py` (Pydantic) | Definición estricta del contrato de datos compartido entre todos los microservicios. |

## Limitaciones Conocidas y Áreas de Mejora

1. **Estado en Memoria Local (`JobStore`):** Actualmente, la gestión de trabajos no es compartida entre réplicas. Si el *Processing Service* escala a 3 réplicas y una solicitud de *polling* alcanza una réplica distinta a la que creó el trabajo, retornará un error HTTP 404. En un entorno de producción, este acoplamiento de estado se resolvería externalizando la persistencia mediante una caché distribuida (como Redis) o una base de datos relacional/NoSQL.
2. **Ausencia de Capa de Seguridad:** El flujo actual no contempla mecanismos de autenticación ni autorización. Como futura mejora, se plantea la implementación de validación de tokens (ej. JWT) directamente en el API Gateway.
3. **Métricas Aisladas del Circuit Breaker:** El conteo de fallos del *Circuit Breaker* existe únicamente a nivel de instancia dentro del Gateway. En un despliegue con múltiples réplicas del Gateway, cada una mantendría su propio umbral. Para optimizar su comportamiento global, el estado del circuito debería centralizarse en un almacén de datos rápido.

## Estructura del Repositorio

```text
iot-monitoring-system/
├── docker-compose.yml
├── requirements.txt
├── shared/                    # Lógica de dominio y utilidades compartidas
│   ├── config.py              # Gestión de variables de entorno
│   ├── models.py              # Contrato de datos (Modelos Pydantic)
│   ├── circuit_breaker.py     # Lógica del Circuit Breaker
│   ├── retry.py               # Algoritmo de backoff exponencial
│   └── messaging/
│       ├── pubsub.py          # Cliente de publicación/suscripción
│       └── rpc.py             # Cliente/Servidor RPC asíncrono
├── gateway/                   # Punto de entrada público (API Gateway)
│   ├── Dockerfile
│   └── app/
│       ├── main.py            # Rutas de entrada para los 3 flujos principales
│       └── load_balancer.py   # Implementación del balanceador round-robin
├── ingestion-service/         # Worker: Recepción y publicación en Pub/Sub
│   ├── Dockerfile
│   └── app/main.py
├── processing-service/        # Worker: Procesamiento y generación de alertas
│   ├── Dockerfile
│   └── app/
│       ├── main.py            # Suscriptor + Servidor RPC + API de polling
│       ├── analysis.py        # Lógica de evaluación de umbrales
│       └── job_store.py       # Almacenamiento local temporal de jobs
├── notification-service/      # Servicio de distribución de notificaciones
│   ├── Dockerfile
│   └── app/
│       ├── main.py            # Endpoints REST y streaming por SSE
│       └── alert_store.py     # Almacenamiento local temporal de alertas
└── scripts/
    └── simulate_sensors.py    # Generador de cargas de prueba

```
