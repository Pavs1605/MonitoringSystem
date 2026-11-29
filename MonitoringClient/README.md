# MonitoringClient

Test WebSocket client that stands in for a frontend (Central D6, D9, D10, D11). It connects to the Central Monitoring
Service feed and logs every READING / ALARM message it receives.

- Main class: `com.monitoring.client.MonitoringClientApp` (green arrow in IntelliJ, or `mvn compile exec:java`).
- Central URL: `src/main/resources/client.properties` (`central.ws.url`, default `ws://localhost:9000/ws/readings`). Override without a rebuild: system property `-Dcentral.ws.url=...` (wins) or environment variable `CENTRAL_WS_URL` (used by Docker Compose).
- Reconnect: if Central is down or the connection drops, it retries after 3 s, 6 s, 12 s. After the 3rd failed retry
  it logs an error and stops. A successful connect resets the count. These values are hard-coded (test client only).
- Tests: `mvn test`. Coverage report: `target/site/jacoco/index.html`.
