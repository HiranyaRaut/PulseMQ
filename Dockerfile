# Multi-stage build for PulseMQ Distributed Event Streaming Broker
FROM maven:3.9-eclipse-temurin-21 AS builder

WORKDIR /build
COPY pom.xml .
COPY pulse-common/pom.xml pulse-common/
COPY pulse-storage/pom.xml pulse-storage/
COPY pulse-protocol/pom.xml pulse-protocol/
COPY pulse-consensus/pom.xml pulse-consensus/
COPY pulse-client/pom.xml pulse-client/
COPY pulse-broker/pom.xml pulse-broker/

RUN mvn -B -q dependency:go-offline || true

COPY pulse-common/src pulse-common/src
COPY pulse-storage/src pulse-storage/src
COPY pulse-protocol/src pulse-protocol/src
COPY pulse-consensus/src pulse-consensus/src
COPY pulse-client/src pulse-client/src
COPY pulse-broker/src pulse-broker/src

RUN mvn -B package -DskipTests

FROM eclipse-temurin:21-jre-alpine

RUN addgroup -S pulsemq && adduser -S pulsemq -G pulsemq \
    && mkdir -p /var/lib/pulsemq/data \
    && chown -R pulsemq:pulsemq /var/lib/pulsemq

WORKDIR /app
COPY --from=builder /build/pulse-broker/target/pulse-broker-*.jar /app/pulse-broker.jar
COPY --from=builder /build/pulse-broker/target/libs /app/libs

ENV PULSEMQ_BROKER_ID=1 \
    PULSEMQ_HOST=0.0.0.0 \
    PULSEMQ_PORT=9092 \
    PULSEMQ_GATEWAY_PORT=8080 \
    PULSEMQ_METRICS_PORT=9090 \
    PULSEMQ_LOG_DIR=/var/lib/pulsemq/data \
    PULSEMQ_AUTH_ENABLED=false \
    PULSEMQ_AGENT_LAG_THRESHOLD=50

EXPOSE 9092 8080 9090

USER pulsemq

HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=3 \
  CMD wget -qO- http://127.0.0.1:${PULSEMQ_GATEWAY_PORT}/healthz || exit 1

ENTRYPOINT ["java", "-XX:+UseZGC", "-jar", "/app/pulse-broker.jar"]
