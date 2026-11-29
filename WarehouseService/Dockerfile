# Build stage: compiles the Spring Boot jar inside Docker (no local Maven or JDK needed)
FROM maven:3.9.9-eclipse-temurin-21 AS build
WORKDIR /build
COPY pom.xml .
RUN mvn -q -B dependency:go-offline
COPY src ./src
RUN mvn -q -B package -DskipTests

# Run stage: JRE only
FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /build/target/*.jar app.jar
EXPOSE 8080 3344/udp 3355/udp
# Settings come from application.properties; docker-compose.yml overrides only the hostnames (env variables)
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
