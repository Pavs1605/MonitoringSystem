# Monitoring System – Principal-level review

Date: 2026-11-29 · Scope: the brief (`Backend-Code-Test-V2.1.pdf`), all five projects, `SYSTEM-ARCHITECTURE.md` and the three decision logs, at git commit `1d7192b`.
Review only: no code was changed. Findings list options and trade-offs; every decision stays with Pavithra.
Already-accepted limitations (not repeated as findings): UDP loss under overload, bad-packet log flooding, rare duplicate alarms from commit-after-processing, single warehouse instance.

**How this was checked**
- Every source, config, test and doc file was read.
- All five test suites were run (`mvn test`, Java 21) on a scratch copy outside your folder. The copy is byte-identical to your local files except `sensor.properties` (see F6).

| Project | Tests | Failures | Line coverage (JaCoCo) |
|---|---|---|---|
| TemperatureSensor | 48 | 0 | 82.9 % |
| HumiditySensor | 48 | 0 | 82.9 % |
| WarehouseService | 31 | 0 | 87.0 % |
| CentralMonitoringService | 22 | 0 | 96.5 % |
| MonitoringClient | 6 | 0 | 83.6 % |

---

## 1. Requirement-by-requirement compliance

| # | Brief requirement | Status | Evidence / gap |
|---|---|---|---|
| R1 | Design a **reactive** system | **Partial** | Reactor Netty at the UDP edges (sensors and warehouse), and WebFlux plus a Reactor sink for the feed. The core path is blocking: JPA saves (on virtual threads), the `@Scheduled` outbox poller, and the `@KafkaListener`. See §3.1. |
| R2 | Warehouse Service collects data from sensors and sends it to Central | Met | UDP → validate → `readings` + `outbox` in one transaction → Kafka (`PacketHandler`, `ReadingService`, `OutboxPoller`). |
| R3 | Central is configured with thresholds for temperature and humidity | Met | Required defaults per sensor type plus optional per warehouse + sensor overrides (F4, resolved). |
| R4 | Central raises an alarm when a measurement crosses its threshold, visible in logs/console | **Met** | A WARN line is logged for every reading above its threshold, however late it arrives (F3 resolved) and for any warehouse+sensor via type defaults (F4 resolved). |
| R5 | Central oversees **multiple warehouses** | **Met** (2026-11-29) | `warehouseId` is in the message, the key and the threshold key. A second warehouse runs with the `w2` profile (W-D41, root README step 9). A second instance needs its own database, because the Liquibase SQL hard-codes the `warehouse.` schema (F15). |
| R6 | Sensor types: temperature, humidity | Met | Sensor table seed, two listeners, `Unit` enum. |
| R7 | Measurements sent via UDP | Met | Reactor Netty `UdpClient` / `UdpServer`. |
| R8 | Temperature on UDP 3344, syntax `sensor_id=t1; value=30`, threshold 35 °C | Met | `PacketParser` regex, `warehouse.udp.listeners[0].port=3344`, threshold 35 CELSIUS, strictly greater (W-D8, C-D26). |
| R9 | Humidity on UDP 3355, syntax `sensor_id=h1; value=40`, threshold 50 % | Met | Same as R8. |
| R10 | No user interaction | Met | |
| R11 | Command line / console output is enough | Met | INFO reading lines and WARN alarm lines in Central. |
| R12 | Test coverage, if possible | Met | 155 tests, 83–97 % line coverage, embedded Kafka and H2 integration tests. |
| R13 | Sensors can be simulated with netcat | Met | A trailing newline is stripped (`PacketParser:26`). The format is strict about spacing: `sensor_id=t1;value=30` (no space) is dropped. See §3.6. |
| R14 | A message broker is an added advantage | Met | Kafka, with an outbox in front of it. |
| R15 | Java or Kotlin | Met | Java 21. |
| R16 | Do NOT mention BeamTrail in the solution | **At risk** | `Backend-Code-Test-V2.1.pdf` is committed to git. Its text contains the name (`pdftotext` finds it). See F1. |
| R17 | Upload to GitHub and share the link | Met | `origin` is `github.com/Pavs1605/MonitoringSystem`, working tree clean. |

---

## 2. Correctness bugs and risks (most severe first)

### F1 · High · The committed brief PDF contains the name the brief says not to mention
> **Status (2026-11-29):** Pavithra is handling this.
- **Where:** `Backend-Code-Test-V2.1.pdf` (tracked by git, present in history).
- **What:** the submission guideline says "Do NOT mention BeamTrail in your solution". The PDF's own text includes that sentence, so the repository contains the name. No other file mentions it (checked with grep).
- **Options:**
  - (a) Remove the file in a new commit. Simple, but the name stays in git history and is visible to anyone who browses old commits.
  - (b) Remove it and rewrite history (for example `git filter-repo`, then a force push). Clean result, but it rewrites published history and anyone who cloned the repo has to re-clone.
  - (c) Keep the PDF out of the repo and paste only the technical requirements into a README section. Keeps the requirements visible, but it is extra text to maintain.

### F2 · High · A Kafka outage of a few seconds makes readings permanently miss Central
> **Status (2026-11-29): resolved** with option (a), W-D40. A broker or network failure keeps the row `pending` and retries it with a 1 s → 60 s backoff until Kafka is back (`next_attempt_at`, changeset 005). `failed` + DLQ is only for non-retryable errors, and a configurable 24 h `give-up-after` marks still-unsent rows `failed` with an ERROR log. WarehouseService now has 35 tests, all passing.
- **Where:** `WarehouseService/.../scheduler/OutboxPoller.java:73-100` and `application.properties:28-32, 50-55`.
- **What:** each attempt times out after about 1 s (`delivery.timeout.ms=1000`). There are 3 retries 1 s apart, so a row is marked `failed` after roughly 4–7 s of broker trouble. Nothing ever moves a `failed` row back to `pending`. The DLQ copy is not consumed by Central (C-D13), and it also fails while the broker is down. So any reading taken during an outage longer than ~7 s never reaches Central and never raises an alarm. The outbox's stated purpose ("keeps the receive path … independent of Kafka being up", W-D19) only covers very short outages.
- **Options:**
  - (a) Retry `pending` rows indefinitely, with backoff and no terminal state for broker or network errors. Keep `failed` + DLQ only for errors that can never succeed (for example serialization). No reading is lost, but a long outage builds a backlog that arrives late (this interacts with F3).
  - (b) Keep the terminal state and add a re-drive: a scheduled job, or an admin endpoint, that resets `failed` to `pending`. Small change, but recovery is manual or periodic.
  - (c) Make the retry window much longer (for example minutes) and raise `stuck-timeout` to match. One config change, but it is still a cliff, only further away.
  - (d) Keep the current behaviour and document it as an accepted limitation. Zero work, but an interviewer is likely to probe it.

### F3 · High · A late reading above the threshold is downgraded to an INFO line, not an alarm
- **Where:** `CentralMonitoringService/.../service/ReadingProcessor.java:79-83` (C-D30).
- **What:** any reading whose `receivedAt` is more than 5 min old is pushed as a READING and logged at INFO ("older than … no alarm check"), even when the value is above the threshold. The decision log says this "only matters on first start or after an expired offset". In practice it also applies to:
  - Central down or restarting for more than 5 min, where the committed offset is valid and the backlog is all older than 5 min;
  - consumer lag;
  - a warehouse outbox backlog (F2 option a);
  - clock skew between the warehouse host and the Central host.
  The D30 rationale also says "sensors send about once a second". The sensors actually send every 2–5 min, so a 5-min window is only one or two readings.
- **Options:**
  - (a) Keep the suppression but log the late breach at WARN with a distinct marker (for example `LATE ALARM`, or a new `messageType`). Nothing is hidden, and an old replay is still clearly marked as old.
  - (b) Suppress only during the replay after a reset: when the group had no committed offset, or for records at or below the end offsets captured at partition assignment. This matches the stated intent exactly, but it needs more code and more tests.
  - (c) Make the window much larger than the sensor interval (for example 30–60 min). Config only, but late breaches are still silent beyond the window.
  - (d) Keep it as is and fix the D30 rationale text. Honest, but the safety gap remains.

> **Status (2026-11-29): resolved.** Pavithra's decision: always raise an ALARM for an over-threshold reading, old or new; the client decides how to show it. The max-age filter (`central.alarm.max-age`) and its clock bean are removed, C-D30 and C-D17 revised. Accepted trade-off: a replay with no valid committed offset (`earliest`) re-raises old alarms. CentralMonitoringService now has 28 tests, all passing.

### F4 · Medium · Thresholds fail open: an unconfigured warehouse or sensor never alarms
> **Status (2026-11-29): resolved** with option (a), C-D25/D38. A required default threshold per sensor type (`central.thresholds.defaults`) and optional per warehouse + sensor overrides (`central.thresholds.overrides`). Central refuses to start without a default. CentralMonitoringService now has 29 tests, all passing.
- **Where:** `ReadingProcessor.java:66-72`, `ThresholdRegistry.java`, `application.properties:40-57` (C-D25, C-D38).
- **What:** thresholds are keyed by warehouse + sensor. When a new warehouse `w2`, or a new sensor `t3`, starts sending, every reading gets a WARN "No threshold configured" and never an ALARM, even at 99 °C. The brief gives one threshold per **type** (35 °C, 50 %), and config grows with warehouses × sensors.
- **Options:**
  - (a) Per-type defaults (`central.thresholds.defaults.TEMPERATURE=35 CELSIUS`) plus optional per warehouse+sensor overrides. Matches the brief, and new sensors are protected straight away. Trade-off: a sensor you don't trust still gets checked.
  - (b) Keep the per-sensor model but make unknown pairs louder (ERROR, or a `messageType` such as `UNMONITORED`). Keeps the allow-list idea (D38), but a real breach can still pass without an alarm.
  - (c) Keep it as is. This is defensible as "Central only trusts known sensors", but expect the "Kashmir vs Jodhpur" rationale to be questioned against the brief's per-type numbers.

### F5 · Medium · The demo may take a long time to show its first alarm
> **Status (2026-11-29):** no change. Pavithra will trigger readings by hand during the demo.
- **Where:** `TemperatureSensor/.../sensor.properties` and `HumiditySensor/.../sensor.properties` (S-D22).
- **What:** with intervals of 2/3/4/5 min, steps of ±2/3, and 70 % odds towards the target, the expected time to the first reading above the threshold is about:
  - t1: ~10 min;
  - t2: ~30 min;
  - h1: ~40 min;
  - h2: ~85 min.
  The minimums are t1 4 min and h1 16 min. An interviewer who runs the system for 5 minutes may see no alarm at all, and especially no humidity alarm.
- **Options:**
  - (a) Add a README section "See an alarm now" with the one-line PowerShell or netcat command (it already exists in the Central README; make it prominent at the root).
  - (b) Add a second properties file or a profile with short demo intervals (for example 2–5 s). It is configurable already, so this is a file plus a README line.
  - (c) Lower the defaults. Simple, but it moves away from the "slow real-world change" intent (S-D8).

### F6 · Medium · The dummy receiver's port is now the real port, so the README steps no longer work
> **Status (2026-11-29): resolved** with option (b). The ports stay at 3344 / 3355. The root README and the `sensor.properties` comments now say to stop the WarehouseService before running the dummy.
- **Where:** `TemperatureSensor/src/main/resources/sensor.properties:43` (`dummy.receiver.port=3344`) and `HumiditySensor/...:43` (`=3355`).
- **What:**
  - The comment on the line above, the root README table and README step 1 all say 13344 / 13355.
  - Following the README (point the sensor at 13344) means nobody is listening on 13344, because the dummy is on 3344.
  - Running the dummy while the WarehouseService is up fails to bind, because both want 3344.
  - The scratch copy in the project files still has 13344 / 13355, so this looks like a local edit that was committed.
- **Options:**
  - (a) Set it back to 13344 / 13355.
  - (b) Keep 3344 / 3355 so the dummy can stand in for the warehouse with no sensor change. Then update the comment and the README, and note that the dummy and the warehouse can't run together.

### F7 · Medium · Scaling Central horizontally splits the live feed
- **Where:** `LiveFeed.java`, `FeedWebSocketHandler.java` (C-D35).
- **What:** with two Central instances in the same consumer group, each instance owns some of the partitions. A WebSocket client connected to instance A only sees readings and alarms from A's partitions. "Every client receives every message" (D35) holds only for a single instance. Not a bug today, but a likely question from an interviewer.
- **Options:**
  - (a) Document single-instance Central as a known limit, like the warehouse.
  - (b) A separate "feed" consumer with a unique group id per instance (each instance reads everything for the feed), while alarms stay in the shared group.
  - (c) Central republishes READING/ALARM to a feed topic, and every instance consumes all of it for its WebSocket clients.

### F8 · Low · The app-level retry can reorder one sensor's readings
- **Where:** `OutboxPoller.java:89-100`.
- **What:** a batch is sent in key order. When reading A for `w1:t1` fails and is retried 1 s later, a later reading B for `w1:t1` from the next poll can be published first. C-D21 and C-D39 say per-sensor order is kept, and SYSTEM-ARCHITECTURE §4.3 says so too. W-D12 says no ordering is needed. Today this is harmless, because every reading is judged on its own (C-D28). It would matter for any future edge-triggered or hysteresis alarm.
- **Options:**
  - (a) Align the docs: say order is best effort.
  - (b) Rely on the producer's own retries (idempotent producer, longer `delivery.timeout.ms`), which keep order per partition, instead of re-sending from the application.
  - (c) Send one key's rows one after another.

### F9 · Low · Starting with Kafka down stalls the poller for minutes
- **Where:** `OutboxPoller.java:69, 124-127` (`max.block.ms=1000`).
- **What:** `kafkaTemplate.send` runs on the poller thread, and `thenCompose` on a completed future runs inline. With no metadata yet (the warehouse starts while Kafka is down), each `send` blocks up to 1 s, one after another. A 200-row batch takes about 200 s before the next poll. No data is lost (the rows are `in_progress`, then reset), but recovery is slow and the logs are noisy.
- **Options:**
  - (a) Accept and document it.
  - (b) Move each send onto the virtual-thread executor, the way the retries already are.
  - (c) Check the broker (or use a small batch) before claiming a full batch.

### F10 · Low · Missing config validation turns a typo into a stalled partition
- **Where:** `CentralProperties.java`, `WarehouseProperties.java`, `ReadingProcessor.java:73`.
- **What:**
  - A threshold with no `unit`, or no `value`, binds as `null`. It then fails with an NPE on every matching record, and each NPE is retried 3 × 3 s (`KafkaConfig`), so that partition stalls about 9 s per reading.
  - A duplicate warehouse+sensor entry fails at startup with an unclear `IllegalStateException: Duplicate key`.
  - On the warehouse side, a missing `outbox` or `kafka` block fails at startup with an NPE.
- **Options:**
  - (a) `@Validated` + `@NotNull`/`@NotBlank` on the property records, so startup fails with a clear message.
  - (b) A check in the `ThresholdRegistry` constructor.
  - (c) Leave it, since the config is the developer's own.

### F11 · Low · Warehouse health reports UP when a UDP listener failed to bind
- **Where:** `UdpListeners.java:42-50` (W-D36, W-D39).
- **What:** the service keeps running on purpose when a port fails to bind, but `/actuator/health` still says UP. Monitoring can't see that half the sensors are not collected.
- **Options:**
  - (a) A small `HealthIndicator` that reports DOWN, or a custom status, when fewer listeners are bound than configured. This goes against W-D39 ("no custom health").
  - (b) Keep it as is, since the ERROR log line is the signal.

### F12 · Low · One failing sensor stops the whole sender app
- **Where:** `TemperatureSensorApp.java:38` / `HumiditySensorApp.java:38`.
- **What:** `Flux.merge(streams).blockLast()` fails fast. If one sensor's `UdpClient.connect()` errors (for example a bad host or port at runtime), the merge errors and every sensor stops. Per-send errors are already handled. Only a connect failure matters here, and it is rare on localhost.
- **Options:**
  - (a) `Flux.mergeDelayError`, or `onErrorResume` per sensor stream with an ERROR log.
  - (b) Keep it: fail fast on a broken setup.

### F13 · Low · MonitoringClient stops for good when a Central restart takes longer than ~21 s
- **Where:** `MonitoringClient/.../FeedClient.java:55-61` (C-D10).
- **What:** the client waits 3 + 6 + 12 = 21 s, then exits. A Spring Boot restart with Kafka rebalancing can take longer than that. The values are hard-coded on purpose (C-D10).
- **Options:** keep (decided); or allow a larger max attempt count or a max delay. That would also bring it in line with the configurable-by-default principle.

### F14 · Low · Documentation says things the code doesn't do
Interviewers often read the docs first, so these matter for credibility:
- **Root `README.md`:** covers only the sensors ("Tonight's live check", "tomorrow's Warehouse receivers"). There is no end-to-end run guide at the root of the repo; the guide is in SYSTEM-ARCHITECTURE §7 and the service READMEs.
- **Root `architecture.md`:**
  - Its status line says everything after the senders is out of scope, and that the receivers are "parked for tomorrow".
  - SYSTEM-ARCHITECTURE links to it as "D1–D38". Its D-numbers appear out of order in places; worth a quick read-through.
- **Central `architecture.md`:**
  - D36 and D39 say "not yet implemented", but §6 says they are done.
  - D17 says "see open items", but §5 says "None".
  - D30's rationale is inaccurate (F3).
- **Warehouse `architecture.md`:** D17 says the UUID is "used downstream for duplicate detection", but Central does not de-duplicate. That is accepted, but the doc claims it does.
- **`SYSTEM-ARCHITECTURE.md` §4.3:** says per-sensor order is kept (F8).
- **Options:** a docs-only pass, or leave as is.

### F15 · Low · The schema name is configurable in three places but hard-coded in SQL
- **Where:** `WarehouseService/src/main/resources/db/changelog/sql/*.sql` (`warehouse.sensor`, `warehouse.readings`, `warehouse.outbox`) vs `application.properties:5, 18-21`.
- **What:** changing `spring.liquibase.default-schema` or `currentSchema` alone breaks the migrations. This matters for R5 (a second warehouse on the same Postgres) and for the configurable-by-default principle.
- **Options:**
  - (a) Remove the `warehouse.` prefix from the SQL and rely on `default-schema` / `currentSchema`.
  - (b) A Liquibase `${schema}` changelog parameter.
  - (c) Keep it and document "one database per warehouse".

> **Status (2026-11-29):** the second-warehouse demo (W-D41) uses (c), a separate database `warehouse_w2`, so no SQL change was needed. (a) or (b) are still open if one shared database is wanted.

### Nits
- `UdpListeners.java:60`: `.<Connection>map(connection -> connection)` does nothing.
- `OutboxPoller.java:75`: logs "Published batch of N" even when some rows went to failed/DLQ.
- `KafkaConfig.java:25`: the recoverer always logs "after 3 retries", including for deserialization errors that were never retried.
- `ReadingListener.java:23`: the SpEL `split(',')` does not trim, so `a, b` subscribes to `" b"`.
- `PacketHandler.java:42`: received time uses `Instant.now()`. Central injects a `Clock`, the warehouse doesn't, so the time is harder to test.
- `LiveFeed.java:34`: `synchronized` on a virtual thread pins its carrier on Java 21 while emitting. It's harmless with concurrency 1 (and the pinning check passed), but it will come up if the thread count is raised.
- Lombok is used only for `@Slf4j`. That's a whole annotation processor for one line per class (this was decided, so it's only a possible question).

---

## 3. Design points an interviewer is likely to probe

### 3.1 "The brief says reactive. Your Kafka consumer and DB writes are blocking."
What is reactive today: UDP in and out (Reactor Netty), the warehouse's event loop never blocking, the WebSocket feed (WebFlux + sink), and the client. What is blocking: JPA saves, the `@Scheduled` outbox poller with `CompletableFuture.join()`, and the `@KafkaListener`.
Ways to frame or change it:
- **(a) Defend "reactive system" in the Reactive Manifesto sense.** The system is message-driven (Kafka), resilient (outbox, at-least-once, per-packet error isolation), elastic (partitions, consumer groups) and responsive (the event loop never blocks). Kafka's pull-based poll is natural backpressure. Reactor Kafka is discontinued, and virtual threads make blocking I/O cheap. *Trade-off:* the interviewer may have meant reactive programming end to end.
- **(b) Async listener, still Spring Kafka.** Recent Spring Kafka versions let a `@KafkaListener` return `Mono`/`CompletableFuture`, and the container acks when it completes. *Trade-off:* acks and ordering need more care. Little real gain, because the processing has no I/O.
- **(c) Reactor Kafka** (or the Spring Cloud Stream reactive binder, which builds on it). End-to-end Flux. *Trade-off:* the library is discontinued (your C-D12 reason).
- **(d) Warehouse with R2DBC + a reactive poller** (`Flux.interval` → R2DBC claim → reactive send). This removes the blocking core where it matters most. *Trade-off:* a large rewrite. Liquibase still needs JDBC, and the transaction outbox becomes harder to explain.
- Be ready to say why virtual threads help a single long-lived consumer thread: honestly, very little. The benefit is consistency with the warehouse, and simple blocking code.

### 3.2 Alarm semantics
- **Every high reading is a separate alarm (C-D28).** Expect "alarm storm?" and "how does the operator know it has cleared?". The alternatives are edge-triggered alarms (raise on crossing, clear on return) with per-sensor state, plus an optional hysteresis band. That needs per-key order (F8) and a state store, or in-memory state plus rebuilding it after a rebalance.
- **Upper bound only (C-D26).** Very low humidity and freezing temperatures are not alarms. Be ready to say why.
- **Late alarms (F3) and unconfigured sensors (F4)** are where "the system silently didn't alarm" questions will land.

### 3.3 Delivery guarantees end to end
- **Your story:** UDP is lossy, then the guarantee starts at the warehouse DB commit, then the outbox, Kafka and per-record commit give at-least-once.
- **Holes an interviewer can find:**
  - F2: the outbox gives up after seconds.
  - F3: late readings are downgraded.
  - No de-duplication, even though a `readingId` exists. An in-memory LRU of recent ids would make duplicates very rare cheaply.
- **"Why an outbox when the input is lossy UDP anyway?"** Because losing a packet on the wire is different from losing a reading you have already accepted and stored.

### 3.4 Multi-warehouse and scaling
- **Warehouse:** a single instance, and the poller needs `SKIP LOCKED` or ShedLock to scale (accepted). A second warehouse needs its own DB (F15).
- **Central:** scales by partitions (3 per topic), but the feed splits (F7). The thresholds are static config, so a change needs a restart.
- **Key `w1:t1`:** good. It removes the sensor-id collision between warehouses.

### 3.5 Clock and time
- `receivedAt` is the warehouse clock; the max-age check uses the Central clock (C-D30 assumes NTP).
- Sensor payloads carry no timestamp, so "measurement time" is really "arrival time". Expect the question "what if the warehouse is behind?".

### 3.6 Input strictness
The parser accepts exactly `sensor_id=<id>; value=<number>`, with one space. A hand-typed `sensor_id=t1;value=36`, or `value=36 ` with an inner trailing space before a newline, is dropped with a WARN. This is defensible (W-D8, "strict brief format"), but an interviewer typing into netcat may hit it.
- **Options:** keep it strict; or allow optional whitespace around `;` and `=`. That is still unambiguous.

### 3.7 Operational footprint for a code test
Running it needs local Postgres and Kafka, plus 5 apps in a set order (no Docker, decided). A reviewer may not have Postgres or Kafka installed.
- **Options:**
  - Keep it, and make the root README a clear 5-minute run guide.
  - A `docker-compose.yml` for the infrastructure only. The apps still run in IntelliJ. This goes against the "no Docker" decision, so it's yours to weigh.

### 3.8 Code duplication between sensor projects
TemperatureSensor and HumiditySensor are byte-for-byte the same apart from names and config (S-D21, two separate projects). Expect a "DRY?" question.
- **Answers:** independent deployables, like real devices; or one simulator app with a `type` setting; or a shared module.

### 3.9 Why a database in the warehouse at all
The brief doesn't ask for history. Your answer is W-D16 (reading history) plus the outbox for reliability. Be ready for "isn't that two stores for one hop?".

---

## 4. Code quality, tests and config

### Strengths worth pointing at in the interview
- The decision numbers in code comments map straight to the logs, so every line is defensible.
- Consistent records, constructor injection, no field injection, clear package layout.
- `PacketHandler`'s per-packet `onErrorResume`, with the call inside the inner `Mono` (W-D25). This is a classic Reactor pitfall, handled and tested (`PacketHandlerTest`).
- Real integration tests:
  - UDP → H2 with the real Liquibase schema;
  - embedded Kafka → a real WebSocket client;
  - offset-commit assertions;
  - the retry-then-skip path.
- Fixed `Clock` and seeded `Random` in tests make the time and probability tests deterministic.
- `BigDecimal` for values and conversions, so there are no float threshold edge cases (95 °F is exactly 35 °C, and that is tested).

### Test gaps
- **No Warehouse → Central contract test.** The JSON shape is duplicated in two `ReadingMessage` records, and each side tests only its own half.
  - Options: a shared JSON sample file used by both test suites; or a test that serialises with the warehouse DTO and deserialises with Central's config.
- **The producer config is never exercised** (`KafkaTemplate` is mocked). The timeouts behind F2 and F9 have no test.
  - Options: embedded Kafka in the warehouse tests (Central already uses it).
- **H2 instead of Postgres (W-D37).** `uuid`, `timestamptz` and the `CREATE SCHEMA` init SQL are only checked in H2's Postgres mode.
  - Options: Testcontainers Postgres for one smoke test (needs Docker at test time).
- **No test for:**
  - an unconfigured *warehouse* getting an alarm (F4);
  - a late breach being visible (F3);
  - the poller behaving correctly over two consecutive polls with a retry in flight (F8).
- **JaCoCo:** HTML report only, with no `check` threshold. This is the open question from earlier; the numbers are already above 80 %.

### Config against the configurable-by-default principle
- **Hard-coded on purpose:** the sensor host (`localhost`, S-D19) and the client retries (C-D10).
- **Hard-coded, not decided:**
  - the schema name in the SQL (F15);
  - the alarm line format;
  - the Lombok logger names;
  - `Unit` (an enum: adding KELVIN needs a code change, which is fine but worth knowing).
- **Credentials** are in plain text in `application.properties` (`postgres/postgres`). That's fine locally.
  - Options: `${DB_PASSWORD:postgres}` placeholders, so the same file works with environment variables.
- **Admin endpoint:** `POST /admin/sensors/refresh` is open with no auth. That's fine for a test; it may come up.

---

## 5. Summary of findings

| ID | Severity | Area | One line |
|---|---|---|---|
| F1 | High | Repo | Committed PDF contains the name the brief says not to mention |
| F2 | High | Warehouse | A Kafka outage over ~7 s permanently loses readings for Central (**resolved**, W-D40) |
| F3 | High | Central | A breach older than 5 min is logged at INFO, with no alarm (**resolved**) |
| F4 | Medium | Central | An unconfigured warehouse/sensor never alarms (fail open) (**resolved**) |
| F5 | Medium | Sensors | Expected time to first alarm is 10–85 min with the defaults |
| F6 | Medium | Sensors | Dummy receiver port = real port; README steps broken (**resolved**) |
| F7 | Medium | Central | More than one Central instance splits the live feed |
| F8 | Low | Warehouse | Retries reorder a sensor's readings; docs claim order |
| F9 | Low | Warehouse | Cold start with Kafka down blocks the poller ~1 s per row |
| F10 | Low | Config | No validation; a null threshold unit stalls a partition |
| F11 | Low | Warehouse | Health is UP when a UDP listener failed to bind |
| F12 | Low | Sensors | One sensor's connect error stops all sensors |
| F13 | Low | Client | Gives up after 21 s, shorter than a Central restart |
| F14 | Low | Docs | Several stale or contradictory statements |
| F15 | Low | Warehouse | Schema name hard-coded in Liquibase SQL |
