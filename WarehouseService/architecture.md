# Warehouse Service (receiver side) – Architecture

> Status: **Receiver design decided (2026-11-28)**; storage and later decisions added the same day (D27–D39). Implemented the same day (see README.md).
> Scope: UDP receive → validate → Postgres readings table + outbox table. Everything after the outbox (poller, Kafka, Central Monitoring Service) is only mentioned as a boundary.
>
> Every item under **Open questions** is undecided and waits on Pavithra's decision.
> Sender design lives in the root `architecture.md` (D1–D38 there). Decision numbers in this document are its own (D1, D2, …).

---

## 1. Scope of this document

How the Warehouse Service receives sensor readings over UDP, validates them, and stores each accepted reading together with an outbox row in one database transaction. The outbox is the hand-off point to the Kafka publisher (next step).

## 2. Requirements from the brief (receiver-relevant)

| Item | Temperature | Humidity |
|---|---|---|
| UDP port (listening) | 3344 | 3355 |
| Payload syntax | `sensor_id=t1; value=30` | `sensor_id=h1; value=40` |
| Threshold (evaluated by Central, not here) | 35 °C | 50 % |

Other relevant points from the brief:
- The system must be **reactive**.
- Java or Kotlin.
- A message broker between Warehouse and Central is optional.

## 3. Decisions

### Service and responsibility

| # | Decision | Reason |
|---|---|---|
| D1 | Warehouse Service is a **Spring Boot** application, **Java 21**, **Maven**. | Spring Boot gives transactions, JPA, Liquibase, Kafka and configuration out of the box; Java 21 and Maven match the senders. |
| D2 | The warehouse is a **collector / gateway that also stores reading history**. **Threshold checks and alarms belong to the Central Monitoring Service**, not the warehouse. | One place owns threshold logic; the warehouse stays simple and does not need to know thresholds. |
| D3 | **One instance per warehouse.** Each physical warehouse runs its own WarehouseService with its own `warehouse.id`, ports and database (D41). Several instances for the *same* warehouse are a future improvement (section 9). | Enough for the brief; the outbox poller does not coordinate between instances. |

### UDP listeners

| # | Decision | Reason |
|---|---|---|
| D4 | **One service with two UDP listeners**: temperature on **3344**, humidity on **3355**, both via **Reactor Netty `UdpServer`**. | Ports come from the brief; Reactor Netty is reactive (brief requirement) and is the same library the senders use. |
| D5 | Listener **host and ports are configurable**. | Pavithra's principle: settings are configurable by default. |
| D6 | **One shared handler** for both listeners, no class hierarchy. If a new payload format appears later, parsing is extracted behind an interface then. | Both types share one payload format, so a hierarchy would be over-engineering now. |
| D7 | **Sensor type is decided by the listening port only.** The payload format stays exactly as in the brief (no type field added). The type itself is stored in the `sensor` table (D29); the port is used to check that the sensor belongs on that port (D9). *(Revised 2026-11-29, D42: the port also decides the unit; there is no `sensor` table.)* | The brief already separates types by port; changing the payload would break the brief's format. |

### Parsing and validation

| # | Decision | Reason |
|---|---|---|
| D8 | **Strict brief format** (`sensor_id=<id>; value=<number>`); number parsing per D31. Leading/trailing whitespace is stripped before the check, so a trailing line ending from netcat/echo (`\n`, `\r\n`) is accepted. | Matches the brief's format. The brief suggests netcat, and `echo "..." \| nc -u` adds a newline; tested in `PacketParserTest` and `UdpToDatabaseIntegrationTest` (2026-11-29). |
| D9 | A packet is **validated in code before it is saved to the DB**: (a) format, (b) the sensor id exists in the **in-memory sensor cache** (D30) and its type matches the listening port (per-port allow-list), (c) the **value type matches what that sensor expects** (numeric for temperature and humidity). A packet that fails any check is dropped (D11). *(Revised 2026-11-29, D42: (b) is removed, there is no allow-list; (a) and (c) stay.)* | Stops junk and unknown senders from entering the database; the type check also catches a sensor sending to the wrong port; the value check means only valid values reach storage. |
| D10 | **No min/max range check in the warehouse.** | Thresholds are Central's job (D2); dropping out-of-range values here could hide real alarms. |
| D11 | **Invalid packets are dropped** and logged at **WARN** with the payload **truncated to ~100 characters**; the listener stream continues. | UDP has no reply channel, so there is nobody to send an error to. Truncation keeps a huge or garbage packet from bloating the log. Known limitation: a flood of bad packets floods the log (rate-limited logging is a future improvement). |
| D12 | **No ordering** of readings is required. | Each reading is judged on its own. |
| D13 | The warehouse records **server received time** (arrival time, not measurement time), stored in the `received_at` column (D27). | The payload carries no timestamp. |

### Storage

| # | Decision | Reason |
|---|---|---|
| D14 | **PostgreSQL**, accessed through **JDBC / Spring Data JPA**. Schema managed by **Liquibase**. | Postgres is OK'd by the interviewer; JPA is the familiar path; Liquibase keeps schema changes versioned and repeatable. |
| D15 | Readings have **no range constraints** and **no unique constraint on sensor id** (one sensor has many readings). | Range checks are not the warehouse's job (D10). |
| D16 | The database also serves as the **reading history**. | Readings are kept after they are published. |
| D27 | **One generic `readings` table** for all sensor types. Columns: `id` (UUID v7, D17), `sensor_id`, `value` (D33), `received_at` (D13). Type and unit come from a **join on `sensor`** (D29). *(Revised 2026-11-29, D42: `sensor_type` and `unit` are columns of `readings`, filled at receive time.)* | Scales to N sensor types without schema changes: a new type is data, not a new table. Type and unit are stored once per sensor, not on every reading. |
| D29 | **`sensor` reference table** with `sensor_id`, `sensor_type`, `unit` (e.g. `CELSIUS`, `PERCENT`). **Rows are seeded by Liquibase.** It is the **source of truth for sensors and the allow-list**. *(Superseded 2026-11-29 by D42.)* | One place defines which sensors exist and what they measure; seeding with Liquibase keeps it versioned with the schema. *(reason drafted, to confirm)* |
| D30 | The `sensor` table is **loaded into an in-memory cache in Spring at startup**; validation lookups (D9) **use the cache**, not the database. *(Superseded 2026-11-29 by D42.)* | Avoids a database round trip per packet on the receive path. *(reason drafted, to confirm)* |
| D31 | **Decimal instead of integer** when parsing values (integers and decimals such as `23.5` are both accepted). | Real sensor readings can be fractional. *(reason drafted, to confirm)* |
| D32 | **No unit conversion in the warehouse.** The value is stored as received. The unit is **`sensor.unit`** (the unit the sensor sends, from the `sensor` table) and travels with the Kafka message, so Central knows how to read the value. | The stored data stays exactly what the sensor sent. *(reason drafted, to confirm)* |
| D33 | The readings `value` column is **VARCHAR**. | A value can be a decimal, an integer, or even text for a future sensor, so the column does not tie the table to one numeric type. |
| D34 | The sensor cache (D30) is refreshed **manually by an admin through an API endpoint** that reloads it from the `sensor` table. The refresh only reloads the cache; it does not create Kafka topics. A new sensor **type** needs config changes (a new UDP listener) and a restart, which creates its topics. *(Superseded 2026-11-29 by D42.)* | A new sensor of an existing type does not need a restart, and the admin controls when the change takes effect. Keeping refresh to the cache keeps it simple. *(first part of reason drafted, to confirm)* |
| D35 | `readings.sensor_id` has a **foreign key** to `sensor.sensor_id`. *(Superseded 2026-11-29 by D42.)* | The database guarantees every reading belongs to a known sensor. *(reason drafted, to confirm)* |
| D17 | **Reading id: UUID v7** (time-ordered), stored in a native Postgres **`uuid`** column, **generated by the warehouse on receipt** with **java-uuid-generator** (`com.fasterxml.uuid`, `Generators.timeBasedEpochGenerator()`). No sensor-id prefix; `sensor_id` is its own column. | Unique without a database round trip; time-ordered, so inserts are near-sequential and the B-tree index stays efficient. Used downstream for **duplicate detection**. |

### Outbox (hand-off to Kafka)

| # | Decision | Reason |
|---|---|---|
| D18 | **Outbox pattern.** The handler calls a service method that inserts the **reading row and an outbox row in one `@Transactional`**. **No Kafka send in this path.** | Prevents loss: either both rows are committed or neither is. Chosen over parallel writes (DB + Kafka) and Kafka-first, which can lose or diverge when one side fails. **The no-loss guarantee starts once the reading is committed.** |
| D19 | A **poller / scheduler** with a **configurable interval** publishes outbox rows to Kafka later (designed in the Kafka step). | Keeps the receive path fast and independent of Kafka being up. |
| D28 | **One generic `outbox` table** for all sensor types. Columns: `id` (UUID), `reading_id` (**FK to `readings.id`**), `retry_count`, `status` (D20), `created_at`, `last_updated_at`, `next_attempt_at` (added 2026-11-29, D40). **No payload copy:** the poller reads the reading through the reference id (since D42 the reading row carries type and unit; no `sensor` join). | No data is replicated in two places. The poller reads one table, and adding a sensor type needs no schema change. |
| D20 | Outbox **status column**: `pending` / `in_progress` / `sent` / `failed`. | Tracks each row's publishing state for the poller. `failed` marks rows that can never be sent (non-retryable error) or that are still unsent after `give-up-after` (D40). A broker outage does **not** make a row `failed`. |
| D21 | **Kafka message key = `sensor_id`**; the reading UUID travels in the message body/header. *(Superseded 2026-11-29 by Central D39: key = `<warehouseId>:<sensorId>`, e.g. `w1:t1`; the message also carries `warehouseId` from `warehouse.id` (Central D36).)* | Same sensor → same partition; the UUID lets Central detect duplicates (D17). |

### Threading

| # | Decision | Reason |
|---|---|---|
| D22 | The **Netty event loop must never block**. The blocking JPA save is handed off to a **virtual-thread `ExecutorService`** (Spring bean) through `Mono.fromCallable(() -> service.save(...)).subscribeOn(scheduler)`. | Each UDP channel is pinned to one event loop thread; a blocking DB call there would stall every packet on that port. Virtual threads are cheap for blocking I/O. |
| D23 | **Concurrency is bounded only by the HikariCP pool.** Pool size and `connectionTimeout` are **configurable**. | Simple; the pool is the real limit on DB work. Occasional loss under overload is acceptable because the brief already uses UDP (lossy by nature). |

### Error handling

| # | Decision | Reason |
|---|---|---|
| D24 | **No separate try/catch** around the save. The exception leaves the `@Transactional` method (clean **rollback**) and is caught by a **per-packet `onErrorResume` inside `flatMap`**, logged at **WARN**, and the packet is dropped. **The listener stream never terminates.** | One error must not kill the listener. `onErrorResume` is used instead of `onErrorContinue`, which Reactor discourages. |
| D25 | **Implementation rule:** the service call must be **inside the inner `Mono`** (`Mono.fromCallable(...)`), never called directly in the `flatMap` lambda. | If called directly, the exception is thrown before the inner `Mono` exists and bypasses `onErrorResume`. |

### Testing

| # | Decision | Reason |
|---|---|---|
| D26 | An **integration test** is needed (UDP packet in → reading + outbox row in the database). | Proves the whole receive path, including the transaction. |
| D36 | **If one UDP port fails to bind, the service keeps running with the listener that works.** | The other sensor type keeps being collected. *(reason drafted, to confirm)* |
| D37 | Integration tests use **H2**. | Pavithra's choice: H2 is enough for the integration tests. |
| D38 | **Unit tests for parsing and validation** (D8, D9). | Covers the rules that decide whether a packet is accepted. *(reason drafted, to confirm)* |
| D39 | **Basic health checks from Spring Boot Actuator's defaults**; no custom health endpoints. | Enough for the brief without extra code. *(reason drafted, to confirm)* |

### Outbox retries (added 2026-11-29 after review F2)

| # | Decision | Reason |
|---|---|---|
| D40 | A **retryable** Kafka failure never ends a row: it stays `pending`, `retry_count` + 1, and `next_attempt_at = now + backoff` (1 s, 2 s, 4 s … max 60 s, configurable). The poller claims `pending` rows with `next_attempt_at <= now` only. `failed` + DLQ is only for **non-retryable** errors (serialisation, record too large). A configurable `give-up-after` (24 h) marks a row that is still unsent `failed` with an ERROR log. New Liquibase changeset `005-outbox-next-attempt.sql` adds the column (existing rows get `created_at`) and replaces the status index with `(status, next_attempt_at)`. | With the old 3 × 1 s retries a Kafka outage of a few seconds turned rows `failed` for good (the DLQ is on the same broker, and nothing re-drove them), so readings never reached Central. Now nothing is lost while Kafka is down and the no-loss guarantee from D18 holds. An end-of-day re-drive was rejected because alarms would arrive hours late. Trade-off: a sensor's readings can be published out of order around a retry (ordering is best effort, D12). |

### Second warehouse (added 2026-11-29)

| # | Decision | Reason |
|---|---|---|
| D41 | A second warehouse is the **same service with the `w2` profile** (`application-w2.properties`): `warehouse.id=w2`, HTTP 8081, UDP 4344/4355, database `warehouse_w2` (same `warehouse` schema inside). Everything else is inherited. Both warehouses publish to the same topics; the key `w2:t1` keeps the sensors apart (Central D39). | No code change: every per-warehouse setting is already a property. A separate database (not a second schema) is used because the Liquibase SQL files name the `warehouse` schema. |

### Unit and type on each reading (added 2026-11-29)

| # | Decision | Reason |
|---|---|---|
| D42 | **Sensor type and unit are stored on every `readings` row when the packet is received**, taken from the UDP listener it arrived on: `warehouse.udp.listeners[n].unit` (default `CELSIUS` on the temperature port, `PERCENT` on the humidity port; configurable, and startup fails if a listener has no type or unit). The **`sensor` table, the in-memory sensor cache, the refresh endpoint (`POST /admin/sensors/refresh`) and the `readings → sensor` foreign key are removed** (Liquibase `006-readings-type-unit.sql`; existing rows are back-filled from `sensor` before it is dropped). Any sensor id with a valid format is accepted on a port (no allow-list). Topics are created from the listener types. A unit sent inside the UDP packet is a future improvement (section 9). Supersedes D29, D30, D34, D35 and part of D7, D9, D27, D28. | Review N2: the unit used to be looked up when the reading was **sent**, so changing a sensor's unit relabelled readings still waiting in the outbox (a pending `36` °C went out as `36 FAHRENHEIT`, so no alarm) and the whole history. Storing type and unit with the reading fixes that, and the duplication per row is accepted. Dropping the sensor table removes the cache, the refresh API and a join from the publish path; the trade-off is that unknown sensor ids are no longer rejected. |

## 4. Components

- **UDP listeners (D4–D7):** two Reactor Netty `UdpServer`s, one per port, both feeding the same handler with the type implied by the port.
- **Handler (D6, D8–D13, D42):** parses and validates the payload, drops and logs invalid packets, stamps the received time, takes type and unit from its listener, then hands the reading to the service on the virtual-thread scheduler (D22, D25).
- **Reading service (D18):** one `@Transactional` method that generates the UUID v7 (D17), inserts the reading, with its type and unit (D42), into the generic `readings` table (D27) and inserts an outbox row referencing the reading with status `pending` (D28).
- **Outbox poller (D19–D21, section 8):** scheduled; resets stuck rows, claims a batch, sends it to Kafka in parallel (one attempt per row), then marks each row sent, schedules a retry with backoff (row stays pending), or marks it failed (+ DLQ for non-retryable errors) (D40).

## 5. Data flow (receiver part)

```
sensors ── UDP "sensor_id=t1; value=31" ──> :3344 (temperature UdpServer) ──┐
sensors ── UDP "sensor_id=h1; value=40" ──> :3355 (humidity UdpServer)   ───┤
                                                                            v
                                         shared handler (on Netty event loop)
                                           1. parse (strict format)
                                           2. validate (format, numeric value)
                                              └─ invalid → WARN (≤100 chars), drop
                                           3. stamp received time; type + unit from the listener (D42)
                                                                            │
                         Mono.fromCallable(() -> service.save(..))          │
                         .subscribeOn(virtual-thread scheduler)             v
                                         @Transactional save
                                           - UUID v7 id
                                           - INSERT reading (generic readings table)
                                           - INSERT outbox row (reading_id, pending)  
                                              └─ error → rollback → onErrorResume → WARN, drop
                                                                            │
                                                                            v
                                         Postgres ──> outbox poller ──> Kafka (topic per type, DLQ)
```

## 6. Properties to keep in mind

Facts, not decisions:
- **UDP is lossy and has no reply:** a dropped packet is never reported back to the sensor.
- **Guarantee boundary:** nothing is guaranteed before the DB commit; after the commit, the outbox makes sure the reading is published.

## 7. Open questions

- None. (Virtual-thread pinning was checked on 2026-11-28: PostgreSQL JDBC 42.7.11 and HikariCP 6.3.3, run with `-Djdk.tracePinnedThreads=full` under a 500-packet burst; no pinning reported.)

## 8. Next step

Kafka publishing: the outbox poller, its scheduling, and the Warehouse → Central message contract.

Already decided for the Kafka step (2026-11-28):
- The poller sends a batch to Kafka **in parallel** (not one by one), then updates each outbox row from its own result. Allowed because no ordering is needed (D12).
- The Kafka message **includes the received time** (`received_at`, D13).
- **One topic per sensor type** (not per sensor). Reason: clear separation and grouping by type; each type can have its own partitions and retention, and a consumer can subscribe to one type. Sensors within a type are spread over partitions by the key (`sensor_id`).
- **Topic name per type:** `readings_sensor_<type>_topic`, e.g. `readings_sensor_temperature_topic`.
- **Topics are created by the warehouse with Spring Kafka `KafkaAdmin`** (`NewTopic`).
- **Retry:** *(revised 2026-11-29, D40; was: up to 3 retries with a fixed 1 s backoff, then `failed` + DLQ.)* A send that fails with a **retryable** error (broker down, timeout, network) keeps the row **`pending`**: `retry_count` + 1 and `next_attempt_at = now + backoff`, with an **exponential backoff of 1 s, 2 s, 4 s … capped at 60 s** (`retry-initial-backoff`, `retry-max-backoff`, configurable). The same poller only claims rows whose `next_attempt_at` has passed, so there is no second scheduler. Readings flow again as soon as Kafka is back.
- **Failed + DLQ:** only for **non-retryable** errors, where the message can never be sent (cannot be serialised, record too large). The row is set to **`failed`** and the message goes to a **separate DLQ topic**, named after the main topic with `_dlq` at the end (e.g. `readings_sensor_temperature_topic_dlq`). A DLQ is for bad messages, not for an unavailable broker. **Give-up cap:** a row still unsent `give-up-after` (default **24 h**, configurable, remove the setting to retry forever) after it was created is marked `failed` with an ERROR log so a human looks at it (no DLQ copy).
- **Stuck rows:** rows left in `in_progress` (for example after a crash) are **reset to `pending`** after a timeout of **10 s** (configurable), using `last_updated_at`. The timeout must be longer than one send attempt (about 1 s); before D40 it had to cover the whole retry window (3 retries × 1 s plus send time), or a row that is still retrying gets reset and sent twice.
- **Outbox rows are kept** after they are sent (no cleanup).
- **Batch size is configurable**, default **200 rows** per poll for our setup (well above the ~4 rows arriving per 1 s poll, with headroom to catch up after a Kafka outage).
- Central's subscription is designed with Central (2026-11-29), not here.
- Message **key = `<warehouseId>:<sensorId>`** (was `sensor_id`, D21; changed by Central D39), plus a `warehouseId` field (Central D36). Message **value is JSON**, with `value` sent as a **string** (as stored, D33). The reading id may go in the body or a header (either is fine); the example has it in the body:

```json
{
  "readingId": "01936b2e-7c4a-7d1e-9f3b-2a6c8e1d4f50",
  "warehouseId": "w1",
  "sensorId": "t1",
  "sensorType": "TEMPERATURE",
  "value": "31",
  "unit": "CELSIUS",
  "receivedAt": "2026-11-28T16:49:11.123Z"
}
```
`unit` is `sensor.unit` (D32), so a Fahrenheit sensor sends `"unit": "FAHRENHEIT"`.

## 9. Future improvements

- Sensor health / staleness check in Central (alert when a sensor stops sending).
- Multiple warehouse instances with poller coordination (ShedLock, or `SELECT ... FOR UPDATE SKIP LOCKED`).
- Rate-limited logging for bad packets.
- Unit inside the UDP packet (e.g. `sensor_id=t1; value=95; unit=FAHRENHEIT`), falling back to the listener's unit when it is missing (D42). Today the unit is fixed per port.
- Optional sensor allow-list again (e.g. from config), if unknown sensor ids must be rejected (D42).
