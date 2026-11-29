# Build stage: compiles the client and copies its runtime dependencies (no local Maven or JDK needed)
FROM maven:3.9.9-eclipse-temurin-21 AS build
WORKDIR /build
COPY pom.xml .
RUN mvn -q -B dependency:go-offline
COPY src ./src
RUN mvn -q -B package -DskipTests dependency:copy-dependencies -DincludeScope=runtime -DoutputDirectory=target/lib

# Run stage: JRE only
FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /build/target/lib ./lib
COPY --from=build /build/target/monitoring-client-*.jar app.jar
# The Central URL comes from client.properties; docker-compose.yml overrides it with CENTRAL_WS_URL
ENTRYPOINT ["java", "-cp", "/app/app.jar:/app/lib/*", "com.monitoring.client.MonitoringClientApp"]
