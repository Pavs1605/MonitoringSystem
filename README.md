# Monitoring System – UDP sensor simulators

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
