# Central Monitoring Service – Architecture

## 1. Scope (from the brief)

- Configured with thresholds for temperature (35 °C) and humidity (50 %).
- Raises an alarm when a measurement crosses its threshold; the alarm must be visible in the logs/console.
- Oversees multiple warehouses; part of a reactive system. No GUI or user interaction required.

## 2. Input from the Warehouse Service

- Kafka, one topic per sensor type: `readings_sensor_<type>_topic` (e.g. `readings_sensor_temperature_topic`).
  DLQ topics `<topic>_dlq` exist but are not consumed by Central.
- Message key = `<warehouseId>:<sensorId>` (e.g. `w1:t1`, D39). JSON value fields: readingId, warehouseId, sensorId, sensorType, value (string), unit, receivedAt.
- The warehouse does not convert units; Central receives the unit the sensor sends.

## 3. Components and flow

```
Warehouse ──Kafka──> Central Monitoring Service ──WebSocket──> MonitoringClient
                     (Spring Boot)                             (plain Java, Reactor Netty)
                       @KafkaListener (virtual threads)
                         -> map JSON to DTO, validate
                         -> threshold check
                         -> log READING / ALARM          (brief's required output)
                         -> emit READING (+ ALARM on a breach) into Reactor sink -> WebFlux WebSocket -> clients
                         -> commit offset (AckMode.RECORD)
```

- **Central Monitoring Service**: Spring Boot, Spring Kafka, Spring WebFlux (WebSocket), Java 21 virtual threads. No database.
- **MonitoringClient**: separate plain-Java app (MonitoringSystem/MonitoringClient) that stands in for a frontend:
  connects to Central's WebSocket and logs what arrives.

## 4. Decision log

### Central – overall
| #  | Decision | Reason |
|----|----------|--------|
| D1 | Central gets its data from a Kafka subscriber reading the warehouse topics. | Kafka is the durable hand-off between warehouse and Central. |
| D2 | The threshold check runs in the Kafka consumer. | The alarm path stays on the durable Kafka side; the live feed is only delivery. |
| D3 | Readings and alarms are written to Central's logs AND pushed to the live feed. | Logs are the brief's required output; if the client misses a message the backend logs still have it. |
| D4 | The live feed is for live viewing only. Messages sent while no client is connected are lost from the feed; accepted. | Kafka and the logs still hold the data. |
| D5 | No database in Central. | Central does not need to keep history. |

### Kafka consumer
| #  | Decision | Reason |
|----|----------|--------|
| D12 | Spring Boot with plain Spring Kafka `@KafkaListener` (not Reactor Kafka). | Reactor Kafka is being discontinued (Spring blog, 2025-05-20); Kafka's poll is blocking at its core anyway; blocking code on virtual threads is simpler to read and defend, and matches the warehouse. Trade-off: Central's Kafka path is not reactive although the brief says "reactive system"; the warehouse UDP edge (Reactor Netty) and Central's WebSocket side (WebFlux) are. |
| D13 | Topics are listed by exact name in config (no pattern). Main reading topics only; DLQ topics not consumed. | Explicit and predictable; DLQ handling is not Central's job. |
| D14 | A record's offset is committed only after Central has checked, logged and pushed it. A crash between processing and commit can repeat a reading (duplicate log/alarm/push); accepted. | No reading is skipped, so no alarm is missed (at-least-once). Exactly-once is not possible because the outputs are logs and WebSocket, not Kafka. |
| D20 | `AckMode.RECORD`: commit after each listener call returns. | Implements D14 with the smallest duplicate window. |
| D15 | One consumer thread for now. | Enough for the brief's load. |
| D21 | Records are processed in order: one listener thread handles each partition's records one by one. | Keeps reading order per partition; needed for any later per-sensor alarm logic. |
| D16 | Consumer group id is configurable. | Settings configurable by default. |
| D17 | Central always resumes from its committed offset. `auto.offset.reset=earliest` applies only when no valid committed offset exists (first start of the group, or the offset expired / points to data deleted by retention). | Prevents losing readings. Trade-off: in those cases old readings are re-processed, so old alarms are logged and pushed again. Accepted by D30: every breach is an alarm, and the client judges age by `receivedAt`. |
| D18 | Messages are mapped straight to a DTO by a JSON deserializer. An unparseable message is logged and skipped, no retry. | A parse failure fails the same way every time, so retrying is pointless. |
| D19 | A message that parses but has a missing/empty field is logged and skipped, no retry. | The sensor's next reading carries the same information. |
| D23 | Virtual threads enabled app-wide (`spring.threads.virtual.enabled=true`). | Simple, one setting; the listener and other blocking work run on virtual threads. (WebFlux's Netty event loop is unaffected.) |
| D24 | A virtual-thread pinning check is done for Central, as for the warehouse (Java 21: `synchronized` code, e.g. inside kafka-clients, can pin a virtual thread). | Confirms virtual threads are not silently pinned to carrier threads. |

### Live feed (WebSocket)
| #  | Decision | Reason |
|----|----------|--------|
| D8 | Live feed transport: WebSocket. | Push-based live feed. |
| D22 | Central's WebSocket side uses Spring WebFlux. The listener emits each READING/ALARM into a Reactor sink, which the WebFlux WebSocket handler streams to clients; emitting does not block. | The WebSocket stays non-blocking even though the Kafka listener is blocking. |
| D7 | Feed (WebSocket) messages: `messageType` = READING or ALARM; `sensorType` = TEMPERATURE / HUMIDITY. READING: readingId, warehouseId, sensorId, sensorType, unit, value, receivedAt, messageType. ALARM: the same plus threshold and thresholdUnit (always sent). **Every valid reading is pushed as a READING; a reading above its threshold is also pushed as an ALARM right after its READING** (same readingId). *(Revised 2026-11-29: before, the ALARM replaced the READING.)* | messageType tells readings and alarms apart; readingId uniquely identifies a reading; warehouseId says where; thresholdUnit makes the alarm unambiguous. |

### MonitoringClient
| #  | Decision | Reason |
|----|----------|--------|
| D6 | The feed client is a separate app that acts only as a WebSocket client and logs incoming data. Central never opens a socket to itself. | No frontend in the brief; the client stands in for one so the inflow can be seen. |
| D9 | Name `MonitoringClient` (MonitoringSystem/MonitoringClient), plain Java like the sensor projects (no Spring Boot). Central WebSocket URL (host, port, path) configurable in a properties file. | Same simple stack as the senders; settings configurable by default. |
| D11 | Reactor Netty as the WebSocket client. | Same library as the sensor senders. |
| D10 | Reconnect with exponential backoff 3s, 6s, 12s (3 retries). After the 3rd failure: log an error and stop. A successful reconnect resets the count. Values are hard-coded. | Recovers on its own; test client only, so a deliberate exception to "configurable by default". |

### Thresholds and alarms
| #  | Decision | Reason |
|----|----------|--------|
| D25 | Thresholds have two levels. **Required defaults per sensor type** (`central.thresholds.defaults[n]`: TEMPERATURE = 35 CELSIUS, HUMIDITY = 50 PERCENT, configurable). **Optional overrides per warehouse + sensor** (`central.thresholds.overrides[n]`); an override wins over its type's default. The service does not start without at least one default, or with an incomplete or duplicate entry. *(Revised 2026-11-29 after review F4: was per warehouse + sensor only.)* | The brief gives one threshold per type; every new warehouse or sensor is checked straight away (no fail-open), while sensors in different places can still get their own limit (e.g. Kashmir vs Jodhpur). |
| D26 | Alarm when value > threshold (strictly greater); upper bound only. | Matches the brief's wording "exceed". |
| D27 | Supported units: CELSIUS and FAHRENHEIT (temperature), PERCENT (humidity). The threshold check converts the reading to the threshold's unit when they differ. A reading with an unknown unit is logged and skipped. The feed and logs show the original value and unit. | The warehouse sends values as received; Central must compare like with like without altering the reported reading. |
| D28 | One alarm per reading above the threshold (no de-duplication while a sensor stays high). | Simple; every high reading is visible. |
| D29 | Alarm logged at WARN, including warehouse id, sensor id, measured value and unit, threshold and unit, and receivedAt, e.g. `******* w1 t1 sensor value 36 CELSIUS has crossed threshold 35 CELSIUS on <receivedAt> *******`. When the reading's unit differs from the threshold's, the converted value (1 decimal, half-up) follows in brackets: `******* w1 t1 sensor value 100 FAHRENHEIT (37.8 CELSIUS) has crossed threshold 35 CELSIUS on <receivedAt> *******`. | Brief: alarm visible in logs/console; the reader sees where, how high, and when. |
| D30 | Every reading above its threshold raises an ALARM, however old it is (no age filter). This includes late readings after a Central restart, consumer lag, a warehouse outbox backlog, and the replay after an offset reset (D17). The alarm carries the reading's `receivedAt`, and the client decides how to show an old alarm. (Revised 2026-11-29, REVIEW F3: replaces the earlier 5-min `central.alarm.max-age` filter.) | The backend's job is to report every breach; how to present it is the client's choice. Sensors send every 2–5 min, so a short age window would hide real breaches after any delay. Trade-off: a replay re-raises old alarms, which only happens when no valid committed offset exists. No clock comparison in Central, so no NTP assumption. |
| D38 | Every reading is checked against its override, else its sensor type's default (D25). Only a reading whose sensor type has no default (e.g. a new type not yet configured) gets a WARN log ("no threshold configured … sensor type X has no default"), no check, and is still logged and pushed as READING. *(Revised 2026-11-29: an unconfigured warehouse + sensor no longer skips the check.)* | No sensor of a known type goes unmonitored; data from an unknown type stays visible. |
| D39 | Warehouse Kafka message key becomes `<warehouseId>:<sensorId>` (e.g. `w1:t1`) instead of `sensorId`. Requires the WarehouseService change (with D36, not yet implemented). | Each physical sensor has its own key, so its readings stay ordered and spread across partitions; matches the threshold key (D25). |

### Kafka consumer (continued)
| #  | Decision | Reason |
|----|----------|--------|
| D31 | A temporary exception while processing a record is retried 3 times with a fixed 3s backoff; after the 3rd failure the record is logged and skipped. (Kafka connection/network drops are handled by the Kafka client's own reconnect.) | Temporary failures may recover; parse/validation failures never do (D18, D19). |
| D32 | Default consumer group id `central-monitoring-service` (configurable, D16). | Pavithra left the name to Claude. |
| D33 | Consumer thread count is configurable (default 1, D15). | Settings configurable by default. |

### Live feed (continued)
| #  | Decision | Reason |
|----|----------|--------|
| D34 | WebSocket endpoint path and port are configurable; defaults port 9000 (warehouse uses 8080) and path `/ws/readings`. | Settings configurable by default; no port clash with the warehouse. |
| D35 | Every connected client receives every message (broadcast). | All clients see the same live feed. |

### Other
| #  | Decision | Reason |
|----|----------|--------|
| D36 | The warehouse sets its id from a config property (e.g. `warehouse.id=w1`) and adds `warehouseId` to every Kafka message. Central uses it for thresholds (D25), logs and the feed. Requires a WarehouseService change (approved 08:24, not yet implemented). | The brief says Central oversees several warehouses. |
| D37 | Kafka is tested with embedded Kafka (spring-kafka-test). | Real broker behaviour in tests without external setup. |

## 5. Open items

None.

## 6. Implementation notes (2026-11-29)

- Code: package `com.monitoring.central` (config, dto, kafka, service, websocket). Code comments cite the D-numbers.
- Order of checks in `ReadingProcessor`: missing field (D19) -> unknown unit / non-numeric value (D27) -> log READING ->
  no threshold (D38) -> unit of another kind than the threshold -> push READING -> `>` threshold (D26) -> ALARM (no age check, D30).
- D18: `ErrorHandlingDeserializer` + `JsonDeserializer`; `DefaultErrorHandler` does not retry a deserialization error.
- D31: `DefaultErrorHandler` with `FixedBackOff(3 s, 3)`; after the last retry the record is logged and its offset committed.
- D22/D35: `Sinks.many().multicast().directBestEffort()`; with no client the message is dropped from the feed (D4).
- D24 pinning check: integration tests run with `-Djdk.tracePinnedThreads=full` reported no pinned virtual threads.
- WarehouseService change done: `warehouse.id=w1`, `warehouseId` in the message, key `w1:t1` (D36, D39).
