package io.pulsemq.client;

import io.pulsemq.common.Header;
import io.pulsemq.common.schema.SchemaConstants;

import java.nio.charset.StandardCharsets;
import java.util.List;

public record ConsumerRecord(
        String topic,
        int partition,
        long offset,
        long timestamp,
        byte[] key,
        byte[] value,
        List<Header> headers
) {
    public ConsumerRecord {
        headers = headers == null ? List.of() : List.copyOf(headers);
    }

    public ConsumerRecord(String topic, int partition, long offset, long timestamp, byte[] key, byte[] value) {
        this(topic, partition, offset, timestamp, key, value, List.of());
    }

    public String keyAsString() {
        return key == null ? null : new String(key, StandardCharsets.UTF_8);
    }

    public String valueAsString() {
        return value == null ? null : new String(value, StandardCharsets.UTF_8);
    }

    public Integer schemaId() {
        for (Header h : headers) {
            if (SchemaConstants.SCHEMA_ID_HEADER.equals(h.key()) && h.value() != null) {
                try {
                    return Integer.parseInt(new String(h.value(), StandardCharsets.UTF_8).trim());
                } catch (NumberFormatException ignored) {
                    return null;
                }
            }
        }
        return null;
    }
}
