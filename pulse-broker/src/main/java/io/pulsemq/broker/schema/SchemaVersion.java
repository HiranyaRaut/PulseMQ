package io.pulsemq.broker.schema;

import io.pulsemq.common.schema.SchemaType;

/**
 * Immutable metadata record representing a registered schema version for a subject.
 */
public record SchemaVersion(
        int id,
        String subject,
        int version,
        SchemaType schemaType,
        String rawSchema,
        String canonicalSchema,
        long createdAtMs
) {}
