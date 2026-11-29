# Warehouse Service

Receives sensor readings over UDP (temperature 3344, humidity 3355), validates them, stores each
reading with an outbox row in Postgres, and publishes outbox rows to Kafka (one topic per sensor type).
Design and decisions: [architecture.md](architecture.md).

## Run locally

Prerequisites (settings in `src/main/resources/application.properties`):
- PostgreSQL on `localhost:5432`, database `postgres`, user `postgres`, password `postgres`. Tables go into the `warehouse` schema, which is created automatically if missing.
- Kafka on `localhost:9092`.

1. Start the service: run `WarehouseApplication` in IntelliJ, or
   ```
   mvn spring-boot:run
   ```
   Liquibase creates the tables and seeds sensors t1, t2 (TEMPERATURE, CELSIUS) and h1, h2 (HUMIDITY, PERCENT).
   The warehouse creates the Kafka topics on startup.
2. Start the senders (TemperatureSensor / HumiditySensor apps) with their default ports 3344 / 3355,
   or send one packet by hand with netcat (a trailing newline is accepted, D8):
   ```
   echo sensor_id=t1; value=36 | ncat -u localhost 3344
   ```
   (`ncat` comes with Nmap on Windows; on Linux/macOS: `echo "sensor_id=t1; value=36" | nc -u -w1 localhost 3344`), or with PowerShell:
   ```
   $c = New-Object System.Net.Sockets.UdpClient; $b = [Text.Encoding]::UTF8.GetBytes("sensor_id=t1; value=36"); $c.Send($b, $b.Length, "localhost", 3344)
   ```

## Check the result

- Readings and outbox rows (psql):
  ```
  select r.sensor_id, r.value, r.received_at, o.status, o.retry_count
  from readings r join outbox o on o.reading_id = r.id
  order by r.received_at desc limit 10;
  ```
- Kafka messages (from the Kafka installation folder):
  ```
  bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic readings_sensor_temperature_topic --from-beginning --property print.key=true
  ```
- Health: `GET http://localhost:8080/actuator/health`
- Refresh the sensor cache after changing the `sensor` table: `POST http://localhost:8080/admin/sensors/refresh`

## Tests

`mvn test` runs unit tests (parsing, validation) and integration tests on H2 (UDP -> DB, outbox poller with a mocked
KafkaTemplate). Coverage report: `target/site/jacoco/index.html`.

## Settings

`warehouse.id` (default `w1`) is sent in every Kafka message and used in the message key `<warehouseId>:<sensorId>`.

Second warehouse: run with `--spring.profiles.active=w2` (`application-w2.properties`: id `w2`, HTTP 8081, UDP 4344/4355, database `warehouse_w2`). See the root README, "Second warehouse" (D41).


All settings are in `src/main/resources/application.properties` (ports, host, pool size, poll interval, batch size,
retry backoff (initial / max), give-up-after, stuck-row timeout, topic naming, partitions).
