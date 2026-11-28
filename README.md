# Monitoring System – UDP sensor simulators

Two separate Maven projects (architecture.md D21). Java 21, Reactor Netty, SLF4J + Logback, JUnit 5 + AssertJ.

| Project | Main class (sender) | Dummy receiver main class | Sends to | Dummy port |
|---|---|---|---|---|
| `TemperatureSensor` | `com.monitoring.sensors.temperature.TemperatureSensorApp` | `com.monitoring.sensors.temperature.DummyReceiverApp` | localhost:3344 | 13344 |
| `HumiditySensor` | `com.monitoring.sensors.humidity.HumiditySensorApp` | `com.monitoring.sensors.humidity.DummyReceiverApp` | localhost:3355 | 13355 |

All settings are in `src/main/resources/sensor.properties` of each project (one full block per sensor).

## Open in IntelliJ
File → Open → select `TemperatureSensor/pom.xml` → "Open as Project". Then do the same for `HumiditySensor/pom.xml` (or add it via the Maven tool window → "+"). Make sure the project SDK is Java 21.

## Run tests
Maven tool window → `Lifecycle` → `test`, or in a terminal inside the project folder: `mvn test`.

## Tonight's live check (dummy receiver, D29)
The sender targets the real ports (3344 / 3355) by default, and the dummy listens on its own port so it never clashes with tomorrow's Warehouse receivers. To watch packets arrive:

1. In `sensor.properties`, set `sensor.t1.port` and `sensor.t2.port` to `13344` (humidity: `sensor.h1.port` / `sensor.h2.port` to `13355`).
2. Run `DummyReceiverApp` (green arrow next to `main`). It logs `Dummy receiver listening on localhost:13344`.
3. Run `TemperatureSensorApp`. The sender logs `Sent [sensor_id=t1; value=30] ...`, the dummy logs `Received from ...: [sensor_id=t1; value=30]`.
4. About 10% of sends fail on purpose (D32) and show as `ERROR ... Failed to send data from sensorId t1 at HH:mm:ss` – the stream continues.
5. Stop both with the red stop button. Set the ports back to 3344 / 3355 for tomorrow.

Terminal alternative (inside the project folder): `mvn compile exec:java` runs the sender; `mvn compile exec:java -Dexec.mainClass=com.monitoring.sensors.temperature.DummyReceiverApp` runs the dummy.
