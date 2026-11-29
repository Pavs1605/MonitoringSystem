# Monitoring System – Architecture

> **Scope note (2026-11-29):** the sensor simulators described here exist only to simulate devices and generate load for testing. They are not an integral part of the solution; the core services are the WarehouseService and the CentralMonitoringService (see [SYSTEM-ARCHITECTURE.md](SYSTEM-ARCHITECTURE.md)).
>
> Status: **Sender design final (2026-11-27)** – no open sender questions. UDP receivers parked for tomorrow.
> Plan: senders tonight (2026-11-27), UDP receivers tomorrow (2026-11-28).
> Everything after the senders (receivers, Warehouse → Central link, thresholds, alarms, message broker) is out of scope for this version.
>
> Every item marked **OPEN** is undecided and waits on Pavithra's decision.

---

## 1. Scope of this document

How simulated sensors produce measurements and send them over UDP towards the Warehouse Service. This replaces manual netcat / PowerShell commands.

## 2. Requirements from the brief (sender-relevant)

| Item | Temperature | Humidity |
|---|---|---|
| UDP port (destination) | 3344 | 3355 |
| Payload syntax | `sensor_id=t1; value=30` | `sensor_id=h1; value=40` |
| Threshold (used later, by Central) | 35 °C | 50 % |

Other relevant points from the brief:
- The system must be **reactive**.
- Java or Kotlin.
- Console output is enough; no GUI, no user interaction.
- Sensors may be simulated with any UDP-capable tool (netcat is given as an example).
- Test coverage is encouraged.

## 3. Decisions

| # | Decision |
|---|---|
| D1 | Language: **Java**. |
| D2 | Sensors are simulated by a **Java sensor simulator** built on **Reactor Netty `UdpClient`**, emitting values in real time (e.g. driven by `Flux.interval`). |
| D3 | Sensors send over **UDP only** (as the brief states). |
| D4 | Destination ports and payload syntax follow the brief exactly (see section 2). |
| D5 | Two separate sender applications: **TemperatureSensor** app and **HumiditySensor** app. |
| D6 | Each app simulates **2 sensors**: TemperatureSensor → `t1`, `t2` (to port 3344); HumiditySensor → `h1`, `h2` (to port 3355). 4 sensors in total. |
| D7 | Send interval is **configurable**. |
| D8 | Values **vary gradually** between readings, to mimic slow real-world change (e.g. morning vs noon). Shape decided in D16/D38. |
| D9 | The step is an **absolute value** in the sensor's unit (°C or % humidity), not relative, so values can actually reach the thresholds. |
| D10 | Values are **clamped to plausible bounds** with a per-sensor **lower limit (min)** and **upper limit (max)** (D13). Both are **configurable per sensor**; the design fixes no values (examples only: temperature 15–45 °C, humidity 0–100 %). |
| D11 | Values are **integers**, as in the PDF (`value=30`). |
| D12 | Each sender app has its own **threshold config mirroring the Central Monitoring Service thresholds** (35 °C / 50 %). Kept in sync **manually**: if Central's threshold changes, the sender's is changed to match. The sender uses it to nudge values towards the threshold (D16). |
| D13 | Configuration is **per sensor**: each of `t1`, `t2`, `h1`, `h2` has its own interval, start value, variance, bounds and threshold, so sensors behave like independent devices. |
| D14 | Each sensor has a configurable **start value** and a configurable **variance** (one setting, see D30). Example: to demo a 50 °C alarm quickly, set start = 30 and variance = 10. Small variance = gradual drift (D8); large variance = fast route to an alarm. |
| D15 | ~~Variance = random step up to ±variance per tick~~ – **superseded by D38** (exact ±variance). |
| D16 | The sender **nudges values towards its mirrored threshold** (D12) so alarms show up in a demo: the odds of the ±variance step favour the target direction (D38; cycle in D23). |
| D17 | Destination **ports are configurable** (defaults 3344 temperature / 3355 humidity, per the brief). |
| D18 | **Send errors** on the sender (e.g. socket/send failure): **log the error and continue** with the next tick; the stream is not stopped. (Note: on a connected UDP socket the OS may report "port unreachable" (ICMP) when nobody listens; Reactor Netty logs that as a WARN on its own receive side, not as a send failure. Sending continues. That WARN is hidden in `logback.xml` to keep the console readable.) |
| D19 | Destination **host is fixed to `localhost`** (demo purpose); not configurable. Ports remain configurable (D17). |
| D20 | **Principle:** settings (ports, intervals, ids, start value, variance, bounds, thresholds, …) are **configurable by default**, with sensible defaults, rather than hard-coded. (This also settles sensor ids: configurable.) **Exception:** host is fixed to `localhost` (D19). |
| D21 | TemperatureSensor and HumiditySensor are **two fully separate projects** (own build, own code). Common logic (random step, nudge, UDP send) is therefore duplicated in each. |
| D22 | **Scheduling: `Flux.interval`**, one stream per sensor at that sensor's configured interval, pushes data automatically for as long as the app runs (no manual sending, no separate scheduler). |
| D23 | **Cycle:** from the start value the value is nudged upwards past the threshold to a **peak = threshold + variance** (e.g. start 30, threshold 60, variance 20 → peak 80), then **walks back down over several ticks** (odds reversed, D38) **to the start value** (D31) and climbs again; the cycle repeats. No separate peak setting. How many alarms fire is the Central Monitoring Service's concern, not the sender's. |
| D24 | **Every setting is listed explicitly per sensor** in the config (no hidden app-level defaults), so each sensor's effective settings are visible in one place. *(Confirmed.)* |
| D25 | Config is supplied via a **properties file** per app. |
| D26 | **Logging: INFO level to the console**, with enough log statements to follow what's happening (e.g. each value sent per sensor). |
| D27 | Build tool: **Maven** (both projects). |
| D28 | **Testing order:** senders are tested tonight (2026-11-27), receivers tomorrow. Approach: dummy receiver (D29). |
| D29 | **Testing tonight: each sender app includes a dummy UDP receiver** used only to verify that packets are actually sent and arrive (the real Warehouse receivers come tomorrow). It is a **small runnable listener inside each app** that **just logs each packet** it receives (INFO, D26), so you can watch packets arrive live. TemperatureSensor's dummy and HumiditySensor's dummy each listen on their **own configurable dummy port** (property in each app's properties file), so they never clash with each other or with tomorrow's real Warehouse receivers. For testing, the sender's target port is set to the dummy's port. *(Revised 2026-11-29, REVIEW F6: the dummy ports are now 3344/3355, the same as the WarehouseService, so the two cannot run at the same time.)* |
| D30 | **One `variance` setting per sensor** serves both purposes: the exact per-tick step (D38, ±variance) and the overshoot above the threshold (D23, peak = threshold + variance). |
| D31 | **After the peak, the value walks back down gradually** over several ticks (±variance steps with reversed odds, D38) until it reaches the start value; no abrupt jump. |
| D32 | **Random send-failure injection (testing):** the sender can randomly fail some sends on purpose, to verify that failures are logged and that the stream continues (D18). **Failure rate: 10%** of sends, **configured per sensor** (D13/D24). A failure mimics a real sensor that sometimes fails to send: a **simulated error is raised before sending** (the datagram is not sent), which runs the real error-handling path (D18). **Failed sends are always logged at ERROR** with sensor id and time, e.g. `Failed to send data from sensorId t1 at 20:52:24`. **No separate on/off flag:** `failureRate=0` means no failures. |
| D33 | Java **21**. |
| D34 | Logging: **SLF4J + Logback**. |
| D35 | Tests: **JUnit 5 + AssertJ**. |
| D36 | Dummy receiver is started via **its own main class** (`DummyReceiverApp`). |
| D37 | Packages: `com.monitoring.sensors.temperature`, `com.monitoring.sensors.humidity`. |
| D38 | **Each tick moves by exactly +variance or −variance** (not a random amount; replaces D15). Nudge = weighted odds: while rising to the peak, +variance with probability `nudgeProbability` and −variance otherwise; while walking back down to the start value, the odds are reversed. `nudgeProbability` is a **per-sensor property** (D24 – listed for every sensor, value **0.7** in the shipped files). Values are still clamped to min/max (D10), so a step is smaller only when it hits a limit. |

## 3a. Implementation notes (sender)

- **Nudge (D16, D38):** weighted odds on an exact ±variance step – see D38. `nudgeProbability` is a per-sensor setting (confirmed by Pavithra).
- **Peak capped at max:** if threshold + variance is above `max`, the value turns at `max` (otherwise it would never reach the peak and never fall).
- **Default ports vs dummy:** sensors target 3344/3355 by default (D17). The dummy listens on the same 3344/3355 (`dummy.receiver.port`, revised 2026-11-29, REVIEW F6), so no sensor change is needed; stop the WarehouseService first (see README.md).

## 4. Sensor Simulator (sender)

**Responsibility:** behave like physical sensors. Each one periodically produces a reading and sends it as a UDP datagram to the Warehouse Service.

**How it sends (based on D2):**
- A reactive stream (`Flux.interval`) per sensor ticks at that sensor's configured interval (D7, D22).
- On each tick a reading value is produced (D16, D23, D38) and formatted as the brief's text payload, e.g. `sensor_id=t1; value=30`.
- The text is sent through a Reactor Netty `UdpClient` connection that targets `localhost` (D19) and the configured port for that sensor type (3344 temperature, 3355 humidity).
- Each reading is exactly one UDP datagram. There is no reply and no acknowledgement (UDP is fire-and-forget).

**Apps (D5, D6):**
- **TemperatureSensor app** – runs sensors `t1` and `t2`, each with its own stream, sending to port 3344.
- **HumiditySensor app** – runs sensors `h1` and `h2`, each with its own stream, sending to port 3355.
- Each sensor's next value is derived from its previous value by exactly ±variance (D9, D11, D38), with odds favouring up on the way to the peak and down on the way back to the start value (D16, D23, D31), clamped to min/max (D10).

## 5. Data flow (sender part)

```
+--------------------------------------+
|  TemperatureSensor app               |
|   t1: Flux.interval -> next value    | -- "sensor_id=t1; value=31" ----+
|   t2: Flux.interval -> next value    | -- "sensor_id=t2; value=29" ----+--> localhost:3344
|   -> format -> UdpClient.send        |
+--------------------------------------+

+--------------------------------------+
|  HumiditySensor app                  |
|   h1: Flux.interval -> next value    | -- "sensor_id=h1; value=40" ----+
|   h2: Flux.interval -> next value    | -- "sensor_id=h2; value=41" ----+--> localhost:3355
|   -> format -> UdpClient.send        |
+--------------------------------------+
```

Step by step:
1. Tick fires.
2. A reading value is produced for one sensor.
3. The payload string is built in the brief's syntax.
4. It is sent as one UDP datagram to `localhost` on the sensor type's port.

## 6. Properties of UDP to keep in mind (sender side)

Facts about the transport, not decisions:
- **Fire-and-forget:** the sender is not told whether the datagram arrived.
- **Sending succeeds even if nobody is listening:** the simulator can run before the receiver exists (useful, since receivers come tomorrow).
- **No backpressure:** the sender's rate is not slowed by the receiver.
- **One send = one datagram = one reading:** no framing needed.

## 7. Open items (senders)

None – all sender questions are answered (D1–D32).

## 8. Parked for tomorrow: UDP receivers

Not designed yet. Already decided: Warehouse Service receives with **Reactor Netty `UdpServer`** on 3344 and 3355. Questions to pick up tomorrow (bind address, parsing/malformed input – drop with log / report as error / fail the stream; this is receiver-only, the sender always formats its own payload, measurement fields, warehouse id source, UDP loss handling, hand-off boundary, receiver testing).

## 9. Out of scope (for now)

- Transport from Warehouse Service to Central Monitoring Service (Kafka was mentioned but is **not decided**).
- Threshold evaluation and alarm logging.
- Multi-warehouse handling.
