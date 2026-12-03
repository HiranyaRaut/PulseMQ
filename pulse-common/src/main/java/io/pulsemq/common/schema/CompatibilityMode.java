package io.pulsemq.common.schema;

/**
 * Schema evolution compatibility modes enforced on subject registration.
 */
public enum CompatibilityMode {
    NONE,
    BACKWARD,
    FORWARD,
    FULL
}
