package io.pulsemq.broker.security;

/**
 * Least-privilege authorization permissions enforced by the PulseMQ HTTP/WebSocket gateway.
 */
public enum Permission {
    PRODUCE,
    CONSUME,
    TOPIC_ADMIN,
    SCHEMA_READ,
    SCHEMA_WRITE,
    AGENT_ADMIN
}
