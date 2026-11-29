# Central Monitoring Service

Consumes warehouse readings from Kafka, checks thresholds (a required default per sensor type, optional per-sensor overrides), logs every reading (INFO) and every alarm (WARN),
and pushes both to a WebSocket live feed. Design and decisions: [architecture.md](architecture.md).

## Run locally

Prerequisites: Kafka on `localhost:9092` (the same broker the Warehouse Service publishes to).

1. Start the Warehouse Service and the sensors (see `../WarehouseService/README.md`).
2. Start Central: run `CentralMonitoringApplication` in IntelliJ, or `mvn spring-boot:run`.
   It listens on port 9000 and consumes `readings_sensor_temperature_topic` and `readings_sensor_humidity_topic`.
3. Start the feed client: run `MonitoringClientApp` in `../MonitoringClient`.

## What you should see

- Central console, every reading:
  `INFO ... Reading w1 t1 TEMPERATURE = 30 CELSIUS at 2026-11-29T09:00:00Z`
- Central console, a reading above its threshold (D26, D29):
  `WARN ... ******* w1 t1 sensor value 36 CELSIUS has crossed threshold 35 CELSIUS on 2026-11-29T09:00:01Z *******`
  (a reading in another unit also shows the converted value, e.g. `value 100 FAHRENHEIT (37.8 CELSIUS)`)
- MonitoringClient console: every reading as JSON with `messageType` READING; a reading above its threshold is followed by a second message with `messageType` ALARM for the same `readingId` (D7).

Send one reading by hand through the warehouse (PowerShell):
```
$c = New-Object System.Net.Sockets.UdpClient; $b = [Text.Encoding]::UTF8.GetBytes("sensor_id=t1; value=36"); $c.Send($b, $b.Length, "localhost", 3344)
```

## Settings

All in `src/main/resources/application.properties`: Kafka address, group id, topics, retry count/backoff, consumer
threads, WebSocket port/path, and the thresholds: required defaults per sensor type (`central.thresholds.defaults[n].*`) and optional overrides per warehouse + sensor (`central.thresholds.overrides[n].*`).
A new sensor of a known type is checked against its type default automatically; add an override only if it needs its own limit (D25, D38).

## Tests

`mvn test`: unit tests (threshold rules, unit conversion) and integration tests on embedded Kafka
(Kafka -> WebSocket client end to end, bad JSON skipped, offsets committed, retry then skip).
Coverage report: `target/site/jacoco/index.html`.
