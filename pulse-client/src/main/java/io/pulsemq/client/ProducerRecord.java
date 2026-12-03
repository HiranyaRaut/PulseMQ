package io.pulsemq.client;

import io.pulsemq.common.Header;
import io.pulsemq.common.schema.SchemaConstants;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

public record ProducerRecord(
        String topic,
        Integer partition,
        byte[] key,
        byte[] value,
        List<Header> headers
) {
    public ProducerRecord {
        headers = headers == null ? List.of() : List.copyOf(headers);
    }

    public ProducerRecord(String topic, Integer partition, byte[] key, byte[] value) {
        this(topic, partition, key, value, List.of());
    }

    public ProducerRecord(String topic, String key, String value) {
        this(
                topic,
                0,
                key == null ? null : key.getBytes(StandardCharsets.UTF_8),
                value == null ? null : value.getBytes(StandardCharsets.UTF_8),
                List.of()
        );
    }

    public ProducerRecord(String topic, byte[] value) {
        this(topic, 0, null, value, List.of());
    }

    public ProducerRecord(String topic, String key, byte[] value) {
        this(topic, 0, key == null ? null : key.getBytes(StandardCharsets.UTF_8), value, List.of());
    }

    public ProducerRecord(String topic, int partition, String key, String value) {
        this(
                topic,
                partition,
                key == null ? null : key.getBytes(StandardCharsets.UTF_8),
                value == null ? null : value.getBytes(StandardCharsets.UTF_8),
                List.of()
        );
    }

    public ProducerRecord(String topic, int partition, String key, byte[] value) {
        this(topic, partition, key == null ? null : key.getBytes(StandardCharsets.UTF_8), value, List.of());
    }

    public ProducerRecord withHeader(String headerKey, String headerValue) {
        List<Header> updated = new ArrayList<>(this.headers);
        updated.add(new Header(headerKey, headerValue));
        return new ProducerRecord(topic, partition, key, value, updated);
    }

    public ProducerRecord withSchemaId(int schemaId) {
        return withHeader(SchemaConstants.SCHEMA_ID_HEADER, String.valueOf(schemaId));
    }
}
