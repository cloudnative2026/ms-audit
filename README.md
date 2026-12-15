# ms-audit

Auditoria / timeline de Pedidos360. Java 21 / Spring Boot y Liquibase. En produccion usa el RDS MySQL compartido (base `audit_db`,
creada al arrancar); el compose general usa PostgreSQL.

Consume, con el consumer group `ms-audit` (concurrencia 3):

- `audit.timeline` (publicado por ms-orders): guarda quien / que / cuando / desde donde.
- `orders.events` (el mismo topico que lee ms-report con su propio group): guarda el historial de
  estados de cada pedido (`order_history`: tipo, estado y total tras cada evento).

Los valores JSON se deserializan directo a los DTO (`ErrorHandlingDeserializer` + `JacksonJsonDeserializer`).
Tras 3 reintentos (1 s) el mensaje va a `<topico>.ms-audit.DLT` (`audit.timeline.ms-audit.DLT`,
`orders.events.ms-audit.DLT`) con los headers de error (excepcion, stack trace, topic/particion/offset
original, consumer group). JSON invalido o eventos incompletos van directo, sin reintentos; el JSON invalido
llega a la DLT con sus bytes originales. Las DLT se declaran con 3 replicas y `min.insync.replicas=2`; el
productor usa `acks=all` e idempotencia. Los mensajes repetidos se ignoran por `eventId`.

## Ejecutar

```sh
docker compose up -d          # MySQL en 3306
./mvnw spring-boot:run        # Kafka en localhost:9092 (compose general)
```

Configuracion: DB_HOST, DB_PORT, DB_USERNAME, DB_PASSWORD, SPRING_KAFKA_BOOTSTRAP_SERVERS,
SERVER_PORT, ENTRA_ISSUER, ENTRA_AUDIENCE.

## API (solo lectura, rol Admin)

| Metodo | Ruta |
| --- | --- |
| GET | /api/v1/audit/events?user=&type=&orderId=&from=&to=&page=0&size=50 |
| GET | /api/v1/audit/event-types |
| GET | /api/v1/audit/orders/{orderId}/history |

`from`/`to` son instantes ISO-8601 (`to` exclusivo). `user` busca por nombre (contiene) o subject exacto.
Orden de `/events`: mas reciente primero; `/history`: mas antiguo primero. Swagger: /swagger-ui/index.html
