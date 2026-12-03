package io.pulsemq.common.schema;

/**
 * Standard record header keys and subject naming conventions for Schema Registry integration.
 */
public final class SchemaConstants {

    private SchemaConstants() {}

    public static final String SCHEMA_ID_HEADER = "pulse.schema.id";

    public static String valueSubject(String topic) {
        return topic + "-value";
    }

    public static String keySubject(String topic) {
        return topic + "-key";
    }
}
