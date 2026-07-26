"""
Librería compartida de mensajería para el sistema de monitoreo IoT distribuido.

Implementa los Message Exchange Patterns (MEPs) vistos en la Unidad 1 del sílabo:
 - Synchronous Request/Response (HTTP directo, ver gateway)
 - Asynchronous Request/Response (RabbitMQ RPC con correlation_id + reply queue)
 - Polling Request/Response (endpoint de estado por job_id)
 - Publish/Subscribe (RabbitMQ topic exchange, MOM - Message Oriented Middleware)

También implementa mecanismos de tolerancia a fallos (Unidad 3):
 - Reintentos con backoff exponencial
 - Circuit breaker
 - Dead Letter Queue (DLQ)
 - Timeouts en llamadas RPC
"""
