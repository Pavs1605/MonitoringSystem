# Monitoring System

Five Maven projects: two UDP sensor simulators, the WarehouseService, the CentralMonitoringService and a test
MonitoringClient. Design: [SYSTEM-ARCHITECTURE.md](SYSTEM-ARCHITECTURE.md). The full end-to-end test is in
[Test the complete flow](#test-the-complete-flow) below.

## UDP sensor simulators

Two separate Maven projects (architecture.md D21). Java 21, Reactor Netty, SLF4J + Logback, JUnit 5 + AssertJ.

| Project | Main class (sender) | Dummy receiver main class | Sends to | Dummy port |
|---|---|---|---|---|
| `TemperatureSensor` | `com.monitoring.sensors.temperature.TemperatureSensorApp` | `com.monitoring.sensors.temperature.DummyReceiverApp` | localhost:3344 | 3344 |
| `HumiditySensor` | `com.monitoring.sensors.humidity.HumiditySensorApp` | `com.monitoring.sensors.humidity.DummyReceiverApp` | localhost:3355 | 3355 |

All settings are in `src/main/resources/sensor.properties` of each project (one full block per sensor).

## Open in IntelliJ
File → Open → select `TemperatureSensor/pom.xml` → "Open as Project". Then do the same for `HumiditySensor/pom.xml` (or add it via the Maven tool window → "+"). Make sure the project SDK is Java 21.

## Run tests
Maven tool window → `Lifecycle` → `test`, or in a terminal inside the project folder: `mvn test`.

## Live check with the dummy receiver (D29)
The dummy receiver listens on the same ports as the WarehouseService (`dummy.receiver.port`: 3344 for temperature, 3355 for humidity), so the sensors need no config change. **Stop the WarehouseService first**: the dummy and the warehouse cannot both bind the same port.

1. Run `DummyReceiverApp` (green arrow next to `main`). It logs `Dummy receiver listening on localhost:3344` (humidity: 3355).
2. Run `TemperatureSensorApp`. The sender logs `Sent [sensor_id=t1; value=30] ...`, the dummy logs `Received from ...: [sensor_id=t1; value=30]`.
3. About 10% of sends fail on purpose (D32) and show as `ERROR ... Failed to send data from sensorId t1 at HH:mm:ss` – the stream continues.
4. Stop both with the red stop button before starting the WarehouseService.

Terminal alternative (inside the project folder): `mvn compile exec:java` runs the sender; `mvn compile exec:java -Dexec.mainClass=com.monitoring.sensors.temperature.DummyReceiverApp` runs the dummy.

## Test the complete flow

Sensors → (UDP) → WarehouseService → Postgres + outbox → Kafka → CentralMonitoringService → (WebSocket) → MonitoringClient.
Commands below are for Windows `cmd`.

### Quick start: everything in Docker (except the sensors)

Needs only Docker Desktop (no local Java, Maven, Postgres or Kafka). From the repo root:
```
docker compose up -d --build
docker compose ps
```
The first build downloads Maven dependencies and takes a few minutes. All five containers should show `Up`, four of them `(healthy)`:
`monitoring-postgres`, `monitoring-kafka`, `monitoring-warehouse`, `monitoring-central`, `monitoring-client`.
They start in the order of section 2 below (Postgres and Kafka, then the warehouse, which creates the topics, then Central, then the client).

**Ports 5432, 9092, 8080, 9000 and UDP 3344/3355 must be free on your machine.** Stop a local PostgreSQL service first (Windows: Services → `postgresql-x64-<version>` → Stop, or `net stop postgresql-x64-<version>` in an admin `cmd`), and stop any WarehouseService, Central or Kafka started from IntelliJ.

Watch Central and the client, then send readings (step 3) or start the sensors from IntelliJ; they reach the warehouse container on `localhost:3344` / `3355` unchanged:
```
docker compose logs -f central-monitoring-service monitoring-client
```
Other useful commands:
```
docker compose logs -f warehouse-service
docker compose restart central-monitoring-service
docker compose up -d --build warehouse-service     (after a code change)
docker compose down                                (stop; add -v to also delete the Postgres data)
```
The apps run with their own `application.properties` / `client.properties`; `docker-compose.yml` only points them at the `postgres` and `kafka` containers (env variables `SPRING_DATASOURCE_URL`, `SPRING_KAFKA_BOOTSTRAP_SERVERS`, `CENTRAL_WS_URL`). Steps 3 to 8 below work the same way; use the `docker exec` commands in step 7 for psql and Kafka.

To run the apps from IntelliJ instead, start only the infrastructure (`docker compose up -d postgres kafka`) and follow sections 1 and 2.

### 1. Prerequisites

| What | Needed |
|---|---|
| Java 21 + Maven | All five projects |
| PostgreSQL | `localhost:5432`, database `postgres`, user/password `postgres`/`postgres`. The `warehouse` schema and tables are created automatically on the first start (Liquibase). |
| Kafka | Broker on `localhost:9092`. Topics are created by the WarehouseService. |
| Ports free | UDP 3344 and 3355 (do not run the dummy receivers), HTTP 8080 (warehouse), 9000 (Central) |

**Option A: Postgres and Kafka in Docker.** From the repo root (stop a local PostgreSQL first, port 5432):
```
docker compose up -d postgres kafka
```
This runs `postgres:16` (5432, also creates the `warehouse_w2` database for step 9) and `apache/kafka:3.9.1` in KRaft mode (9092 for apps on your machine), with the same addresses as the default settings.

**Option B: local installs.** Start Kafka from the Kafka folder if it is not running (KRaft mode, after the one-time `kafka-storage` format):
```
bin\windows\kafka-server-start.bat config\server.properties
```

### 2. Start order

Run each with the green arrow in IntelliJ, or with the command shown, from the project folder:

| # | Project | IntelliJ main class | Terminal | Ready when the log shows |
|---|---|---|---|---|
| 1 | `WarehouseService` | `WarehouseApplication` | `mvn spring-boot:run` | `TEMPERATURE listener bound on ...:3344`, `HUMIDITY listener bound on ...:3355`, `Sensor cache loaded: 4 sensors [h1, h2, t1, t2]` |
| 2 | `CentralMonitoringService` | `CentralMonitoringApplication` | `mvn spring-boot:run` | `Netty started on port 9000` and partitions assigned for group `central-monitoring-service` |
| 3 | `MonitoringClient` | `MonitoringClientApp` | `mvn compile exec:java` | `Connected to ws://localhost:9000/ws/readings` |
| 4 | `TemperatureSensor`, `HumiditySensor` (optional) | `TemperatureSensorApp`, `HumiditySensorApp` | `mvn compile exec:java` | `Sent [sensor_id=t1; value=...]` |

The simulators send slowly (t1 every 2 min, t2 3 min, h1 4 min, h2 5 min), so for a demo send readings by hand (step 3).

### 3. Send readings by hand

With netcat, as the brief suggests (the trailing newline that `echo` adds is accepted, W-D8). On Windows use `ncat` (installed with Nmap):
```
echo sensor_id=t2; value=36 | ncat -u localhost 3344
```
On Linux/macOS: `echo "sensor_id=t2; value=36" | nc -u -w1 localhost 3344`.

Without netcat, from any `cmd` window with PowerShell. Temperature sensors use port 3344, humidity sensors 3355. Thresholds: temperature 35 CELSIUS, humidity 50 PERCENT; an alarm needs a value strictly greater.

```
:: t1 normal (READING)
powershell -c "$c=New-Object Net.Sockets.UdpClient; $b=[Text.Encoding]::UTF8.GetBytes('sensor_id=t1; value=30'); [void]$c.Send($b,$b.Length,'localhost',3344)"
:: t2 above 35 (ALARM)
powershell -c "$c=New-Object Net.Sockets.UdpClient; $b=[Text.Encoding]::UTF8.GetBytes('sensor_id=t2; value=36'); [void]$c.Send($b,$b.Length,'localhost',3344)"
:: h1 normal (READING)
powershell -c "$c=New-Object Net.Sockets.UdpClient; $b=[Text.Encoding]::UTF8.GetBytes('sensor_id=h1; value=45'); [void]$c.Send($b,$b.Length,'localhost',3355)"
:: h2 above 50 (ALARM)
powershell -c "$c=New-Object Net.Sockets.UdpClient; $b=[Text.Encoding]::UTF8.GetBytes('sensor_id=h2; value=55'); [void]$c.Send($b,$b.Length,'localhost',3355)"
```

### 4. What to expect in each console

| Console | Normal reading | Reading above threshold |
|---|---|---|
| WarehouseService | `INFO ... Stored TEMPERATURE reading <uuid> : sensor_id=t1; value=30`, then `Processed batch of 1 outbox rows` | same (the warehouse does not check thresholds) |
| CentralMonitoringService | `INFO ... Reading w1 t1 TEMPERATURE = 30 CELSIUS at <receivedAt>` | the INFO line, then `WARN ... ******* w1 t2 sensor value 36 CELSIUS has crossed threshold 35 CELSIUS on <receivedAt> *******` |
| MonitoringClient | `Received: {"messageType":"READING","readingId":"<uuid>","warehouseId":"w1","sensorId":"t1",...}` | `Received: {"messageType":"ALARM",...,"threshold":35,"thresholdUnit":"CELSIUS"}` |

### 5. Invalid input (dropped at the warehouse)

Each logs `WARN ... Dropped invalid packet on ... port (...)` in the WarehouseService and reaches neither Central nor the client:
```
:: unknown sensor
powershell -c "$c=New-Object Net.Sockets.UdpClient; $b=[Text.Encoding]::UTF8.GetBytes('sensor_id=t9; value=30'); [void]$c.Send($b,$b.Length,'localhost',3344)"
:: humidity sensor on the temperature port
powershell -c "$c=New-Object Net.Sockets.UdpClient; $b=[Text.Encoding]::UTF8.GetBytes('sensor_id=h1; value=30'); [void]$c.Send($b,$b.Length,'localhost',3344)"
:: wrong format / non-numeric value
powershell -c "$c=New-Object Net.Sockets.UdpClient; $b=[Text.Encoding]::UTF8.GetBytes('sensor_id=t1;value=hot'); [void]$c.Send($b,$b.Length,'localhost',3344)"
```

### 6. Fahrenheit (unit conversion in Central)

The unit comes from the warehouse `sensor` table. Switch t2 to Fahrenheit, reload the warehouse cache, and send 100 °F (37.8 °C):
```
psql -U postgres -d postgres -c "update warehouse.sensor set unit='FAHRENHEIT' where sensor_id='t2'"
curl -X POST http://localhost:8080/admin/sensors/refresh
powershell -c "$c=New-Object Net.Sockets.UdpClient; $b=[Text.Encoding]::UTF8.GetBytes('sensor_id=t2; value=100'); [void]$c.Send($b,$b.Length,'localhost',3344)"
```
Central logs `******* w1 t2 sensor value 100 FAHRENHEIT (37.8 CELSIUS) has crossed threshold 35 CELSIUS on ... *******`; the client gets the value as sent (`100`, `FAHRENHEIT`). Send `value=95` (exactly 35 °C) for a READING only. Switch back afterwards:
```
psql -U postgres -d postgres -c "update warehouse.sensor set unit='CELSIUS' where sensor_id='t2'"
curl -X POST http://localhost:8080/admin/sensors/refresh
```

### 7. Check the database and Kafka

Latest readings and their outbox status (`sent` once published):
```
psql -U postgres -d postgres -c "select r.sensor_id, r.value, r.received_at, o.status, o.retry_count from warehouse.readings r join warehouse.outbox o on o.reading_id = r.id order by r.received_at desc limit 10"
```
Kafka messages and Central's lag, from the Kafka folder (`LAG` 0 means Central has processed everything):
```
bin\windows\kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic readings_sensor_temperature_topic --from-beginning --property print.key=true
bin\windows\kafka-consumer-groups.bat --bootstrap-server localhost:9092 --describe --group central-monitoring-service
```
The key is `w1:<sensorId>`. Warehouse health: `curl http://localhost:8080/actuator/health`.

With Docker (option A) there is no local `psql` or Kafka folder needed; run the same tools inside the containers:
```
docker exec -it monitoring-postgres psql -U postgres -d postgres -c "select r.sensor_id, r.value, o.status from warehouse.readings r join warehouse.outbox o on o.reading_id = r.id order by r.received_at desc limit 10"
docker exec -it monitoring-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group central-monitoring-service
docker exec -it monitoring-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic readings_sensor_temperature_topic --from-beginning --property print.key=true
```
For the Fahrenheit test (step 6) use `docker exec -it monitoring-postgres psql -U postgres -d postgres -c "..."` in place of `psql ...`.

### 8. Failure checks (optional)

- **Central down:** stop Central, send a few readings (they pile up in Kafka; `kafka-consumer-groups` shows `LAG` > 0), start Central again. It resumes from its committed offset, logs every missed reading, and raises an ALARM for every one above its threshold, however old (C-D17, C-D30).
- **Kafka down:** stop Kafka, send a reading. The warehouse still stores it and logs `WARN ... Send of reading ... failed (retry n in ...)` with a growing backoff (1 s up to 60 s); the outbox row stays `pending`. Start Kafka again and the row is sent and reaches Central (W-D40).
- **Client down:** stop the MonitoringClient. Central keeps logging; messages sent while no client is connected are not replayed to the feed (C-D4). On start, the client retries 3 s, 6 s, 12 s if Central is not up yet.

### 9. Second warehouse (multi-warehouse monitoring)

Each physical warehouse runs its own WarehouseService with its own `warehouse.id`, UDP ports, HTTP port and database (W-D3, W-D41). The `w2` profile (`WarehouseService/src/main/resources/application-w2.properties`) sets exactly those:

| Setting | w1 (default) | w2 (profile `w2`) |
|---|---|---|
| `warehouse.id` | `w1` | `w2` |
| UDP temperature / humidity | 3344 / 3355 | 4344 / 4355 |
| HTTP (`server.port`) | 8080 | 8081 |
| Database | `postgres` | `warehouse_w2` (same `warehouse` schema inside) |

1. Create the database once (the Docker Postgres already did this):
   ```
   psql -U postgres -c "create database warehouse_w2"
   ```
2. Keep w1, Central and the client running (in Docker or IntelliJ). Start the second warehouse from the `WarehouseService` folder:
   ```
   mvn spring-boot:run -Dspring-boot.run.profiles=w2
   ```
   In IntelliJ: copy the `WarehouseApplication` run configuration and set *Active profiles* to `w2` (or add the program argument `--spring.profiles.active=w2`).
   It logs `TEMPERATURE listener bound on ...:4344`, `HUMIDITY listener bound on ...:4355`, and seeds its own t1, t2, h1, h2.
3. Send the same sensor ids to each warehouse:
   ```
   echo sensor_id=t1; value=30 | ncat -u localhost 3344
   echo sensor_id=t1; value=36 | ncat -u localhost 4344
   echo sensor_id=h1; value=55 | ncat -u localhost 4355
   ```
   (PowerShell variant: the step 3 commands with port 4344 / 4355.)
4. Central shows both warehouses apart, with the default thresholds applied to the new pairs (C-D25, C-D38):
   ```
   INFO ... Reading w1 t1 TEMPERATURE = 30 CELSIUS at ...
   INFO ... Reading w2 t1 TEMPERATURE = 36 CELSIUS at ...
   WARN ... ******* w2 t1 sensor value 36 CELSIUS has crossed threshold 35 CELSIUS on ... *******
   WARN ... ******* w2 h1 sensor value 55 PERCENT has crossed threshold 50 PERCENT on ... *******
   ```
   The client receives `"warehouseId":"w2"`. Kafka keys are `w2:t1`, `w2:h1`. To give one w2 sensor its own limit, add a `central.thresholds.overrides[n]` entry in Central (warehouse `w2`, sensor `t1`).
5. Check w2's own rows: `psql -U postgres -d warehouse_w2 -c "select sensor_id, value, received_at from warehouse.readings order by received_at desc limit 5"`.

To point a simulator at w2 instead of w1, change that sensor's port in its `sensor.properties` to 4344 (temperature) or 4355 (humidity).
