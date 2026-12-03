package io.pulsemq.broker.schema;

import io.pulsemq.common.ErrorCode;
import io.pulsemq.common.Header;
import io.pulsemq.common.JsonUtils;
import io.pulsemq.common.Record;
import io.pulsemq.common.RecordBatch;
import io.pulsemq.common.schema.CompatibilityMode;
import io.pulsemq.common.schema.JsonSchemaValidator;
import io.pulsemq.common.schema.SchemaConstants;
import io.pulsemq.common.schema.SchemaType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Thread-safe, disk-persisted Schema Registry managing schema versions,
 * evolution compatibility rules, and broker-side payload validation.
 */
public class SchemaRegistry {

    private static final Logger log = LoggerFactory.getLogger(SchemaRegistry.class);
    private static final String SNAPSHOT_FILE = "schemas.json";

    public record RegisterResult(ErrorCode errorCode, int id, int version, String errorMessage) {}

    public record ValidationOutcome(ErrorCode errorCode, String errorMessage) {
        public static ValidationOutcome ok() {
            return new ValidationOutcome(ErrorCode.NONE, null);
        }
    }

    private final File storageDir;
    private final ReentrantLock lock = new ReentrantLock();
    private final AtomicInteger nextId = new AtomicInteger(1);
    private final ConcurrentMap<Integer, SchemaVersion> schemasById = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, CopyOnWriteArrayList<SchemaVersion>> schemasBySubject = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, CompatibilityMode> subjectCompatibility = new ConcurrentHashMap<>();
    private volatile CompatibilityMode defaultCompatibility = CompatibilityMode.BACKWARD;

    public SchemaRegistry() {
        this(null);
    }

    public SchemaRegistry(File storageDir) {
        this.storageDir = storageDir;
        if (storageDir != null) {
            loadFromDisk();
        }
    }

    public RegisterResult register(String subject, SchemaType schemaType, String rawSchema) {
        if (subject == null || subject.isBlank()) {
            return new RegisterResult(ErrorCode.INVALID_SCHEMA, -1, -1, "Subject cannot be blank");
        }
        SchemaType type = schemaType != null ? schemaType : SchemaType.JSON;

        String canonical;
        try {
            canonical = JsonSchemaValidator.canonicalizeAndVerify(rawSchema);
        } catch (Exception e) {
            return new RegisterResult(ErrorCode.INVALID_SCHEMA, -1, -1, e.getMessage());
        }

        lock.lock();
        try {
            CopyOnWriteArrayList<SchemaVersion> versions =
                    schemasBySubject.computeIfAbsent(subject, k -> new CopyOnWriteArrayList<>());

            // Deduplicate identical canonical schemas within the same subject
            for (SchemaVersion existing : versions) {
                if (existing.schemaType() == type && existing.canonicalSchema().equals(canonical)) {
                    return new RegisterResult(ErrorCode.NONE, existing.id(), existing.version(), null);
                }
            }

            if (!versions.isEmpty()) {
                SchemaVersion latest = versions.get(versions.size() - 1);
                CompatibilityMode mode = getCompatibility(subject);
                JsonSchemaValidator.CompatibilityResult compat =
                        JsonSchemaValidator.checkCompatibility(mode, latest.rawSchema(), rawSchema);
                if (!compat.compatible()) {
                    return new RegisterResult(ErrorCode.INCOMPATIBLE_SCHEMA, -1, -1, compat.reason());
                }
            }

            int id = nextId.getAndIncrement();
            int version = versions.size() + 1;
            SchemaVersion created = new SchemaVersion(
                    id, subject, version, type, rawSchema, canonical, System.currentTimeMillis()
            );
            versions.add(created);
            schemasById.put(id, created);
            persistToDisk();

            log.info("Registered schema id={} subject='{}' version={} type={}", id, subject, version, type);
            return new RegisterResult(ErrorCode.NONE, id, version, null);
        } finally {
            lock.unlock();
        }
    }

    public JsonSchemaValidator.CompatibilityResult testCompatibility(
            String subject,
            String versionParam,
            SchemaType schemaType,
            String candidateRawSchema
    ) {
        try {
            JsonSchemaValidator.canonicalizeAndVerify(candidateRawSchema);
        } catch (Exception e) {
            return JsonSchemaValidator.CompatibilityResult.incompatible("Invalid schema: " + e.getMessage());
        }

        List<SchemaVersion> versions = schemasBySubject.get(subject);
        if (versions == null || versions.isEmpty()) {
            return JsonSchemaValidator.CompatibilityResult.ok();
        }

        SchemaVersion target;
        if ("latest".equalsIgnoreCase(versionParam)) {
            target = versions.get(versions.size() - 1);
        } else {
            int ver = Integer.parseInt(versionParam);
            target = getBySubjectAndVersion(subject, ver);
            if (target == null) {
                return JsonSchemaValidator.CompatibilityResult.incompatible(
                        "Version " + ver + " not found for subject " + subject);
            }
        }

        return JsonSchemaValidator.checkCompatibility(
                getCompatibility(subject), target.rawSchema(), candidateRawSchema);
    }

    public SchemaVersion getById(int id) {
        return schemasById.get(id);
    }

    public SchemaVersion getLatest(String subject) {
        List<SchemaVersion> list = schemasBySubject.get(subject);
        if (list == null || list.isEmpty()) return null;
        return list.get(list.size() - 1);
    }

    public SchemaVersion getBySubjectAndVersion(String subject, int version) {
        List<SchemaVersion> list = schemasBySubject.get(subject);
        if (list == null || list.isEmpty()) return null;
        for (SchemaVersion sv : list) {
            if (sv.version() == version) return sv;
        }
        return null;
    }

    public List<String> listSubjects() {
        List<String> subjects = new ArrayList<>();
        for (Map.Entry<String, CopyOnWriteArrayList<SchemaVersion>> e : schemasBySubject.entrySet()) {
            if (!e.getValue().isEmpty()) {
                subjects.add(e.getKey());
            }
        }
        Collections.sort(subjects);
        return subjects;
    }

    public List<Integer> listVersions(String subject) {
        List<SchemaVersion> list = schemasBySubject.get(subject);
        if (list == null) return Collections.emptyList();
        List<Integer> versions = new ArrayList<>(list.size());
        for (SchemaVersion sv : list) {
            versions.add(sv.version());
        }
        return versions;
    }

    public CompatibilityMode getDefaultCompatibility() {
        return defaultCompatibility;
    }

    public void setDefaultCompatibility(CompatibilityMode mode) {
        if (mode == null) throw new IllegalArgumentException("Compatibility mode cannot be null");
        lock.lock();
        try {
            this.defaultCompatibility = mode;
            persistToDisk();
        } finally {
            lock.unlock();
        }
    }

    public CompatibilityMode getCompatibility(String subject) {
        return subjectCompatibility.getOrDefault(subject, defaultCompatibility);
    }

    public void setCompatibility(String subject, CompatibilityMode mode) {
        if (subject == null || subject.isBlank()) {
            throw new IllegalArgumentException("Subject cannot be blank");
        }
        if (mode == null) throw new IllegalArgumentException("Compatibility mode cannot be null");
        lock.lock();
        try {
            subjectCompatibility.put(subject, mode);
            persistToDisk();
        } finally {
            lock.unlock();
        }
    }

    public JsonSchemaValidator.ValidationResult validatePayload(String subject, byte[] payload) {
        SchemaVersion latest = getLatest(subject);
        if (latest == null) {
            return JsonSchemaValidator.ValidationResult.fail("No schema registered for subject: " + subject);
        }
        return JsonSchemaValidator.validate(latest.rawSchema(), payload);
    }

    /**
     * Validates an entire RecordBatch destined for a topic.
     * Enforces <topic>-value and optional <topic>-key schemas if registered,
     * as well as any explicit `pulse.schema.id` header pinned on individual records.
     */
    public ValidationOutcome validateBatch(String topic, RecordBatch batch) {
        if (topic == null || topic.startsWith("__") || batch == null || batch.isControlBatch()) {
            return ValidationOutcome.ok();
        }

        String valueSubject = SchemaConstants.valueSubject(topic);
        String keySubject = SchemaConstants.keySubject(topic);
        SchemaVersion latestValueSchema = getLatest(valueSubject);
        SchemaVersion latestKeySchema = getLatest(keySubject);

        for (Record record : batch.records()) {
            Integer headerSchemaId = extractSchemaId(record);

            if (headerSchemaId != null) {
                SchemaVersion pinned = schemasById.get(headerSchemaId);
                if (pinned == null) {
                    return new ValidationOutcome(ErrorCode.SCHEMA_NOT_FOUND,
                            "Referenced schema ID not found: " + headerSchemaId);
                }
                JsonSchemaValidator.ValidationResult res =
                        JsonSchemaValidator.validate(pinned.rawSchema(), record.value());
                if (!res.valid()) {
                    return new ValidationOutcome(ErrorCode.SCHEMA_VALIDATION_FAILED, res.errorMessage());
                }
            } else if (latestValueSchema != null) {
                JsonSchemaValidator.ValidationResult res =
                        JsonSchemaValidator.validate(latestValueSchema.rawSchema(), record.value());
                if (!res.valid()) {
                    return new ValidationOutcome(ErrorCode.SCHEMA_VALIDATION_FAILED, res.errorMessage());
                }
            }

            if (latestKeySchema != null && record.key() != null) {
                JsonSchemaValidator.ValidationResult keyRes =
                        JsonSchemaValidator.validate(latestKeySchema.rawSchema(), record.key());
                if (!keyRes.valid()) {
                    return new ValidationOutcome(ErrorCode.SCHEMA_VALIDATION_FAILED, keyRes.errorMessage());
                }
            }
        }

        return ValidationOutcome.ok();
    }

    private static Integer extractSchemaId(Record record) {
        if (record.headers() == null || record.headers().isEmpty()) {
            return null;
        }
        for (Header h : record.headers()) {
            if (SchemaConstants.SCHEMA_ID_HEADER.equals(h.key()) && h.value() != null) {
                String raw = new String(h.value(), StandardCharsets.UTF_8).trim();
                try {
                    return Integer.parseInt(raw);
                } catch (NumberFormatException e) {
                    return -1; // triggers SCHEMA_NOT_FOUND
                }
            }
        }
        return null;
    }

    private void persistToDisk() {
        if (storageDir == null) return;
        try {
            if (!storageDir.exists() && !storageDir.mkdirs()) {
                log.warn("Could not create schema storage dir {}", storageDir);
                return;
            }
            Map<String, Object> root = new LinkedHashMap<>();
            root.put("nextId", nextId.get());
            root.put("defaultCompatibility", defaultCompatibility.name());

            Map<String, String> compatMap = new LinkedHashMap<>();
            for (Map.Entry<String, CompatibilityMode> e : subjectCompatibility.entrySet()) {
                compatMap.put(e.getKey(), e.getValue().name());
            }
            root.put("subjectCompatibility", compatMap);

            List<Map<String, Object>> schemaList = new ArrayList<>();
            List<Integer> ids = new ArrayList<>(schemasById.keySet());
            Collections.sort(ids);
            for (int id : ids) {
                SchemaVersion sv = schemasById.get(id);
                Map<String, Object> item = new LinkedHashMap<>();
                item.put("id", sv.id());
                item.put("subject", sv.subject());
                item.put("version", sv.version());
                item.put("schemaType", sv.schemaType().name());
                item.put("rawSchema", sv.rawSchema());
                item.put("canonicalSchema", sv.canonicalSchema());
                item.put("createdAtMs", sv.createdAtMs());
                schemaList.add(item);
            }
            root.put("schemas", schemaList);

            File target = new File(storageDir, SNAPSHOT_FILE);
            File tmp = new File(storageDir, SNAPSHOT_FILE + ".tmp");
            Files.writeString(tmp.toPath(), JsonUtils.toJson(root), StandardCharsets.UTF_8);
            Files.move(tmp.toPath(), target.toPath(), StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            log.error("Failed to persist schemas to disk", e);
        }
    }

    @SuppressWarnings("unchecked")
    private void loadFromDisk() {
        File target = new File(storageDir, SNAPSHOT_FILE);
        if (!target.exists()) return;
        try {
            String json = Files.readString(target.toPath(), StandardCharsets.UTF_8);
            if (json.isBlank()) return;
            Map<String, Object> root = JsonUtils.parseObject(json);

            Integer savedNextId = JsonUtils.asInt(root, "nextId");
            if (savedNextId != null) {
                nextId.set(savedNextId);
            }
            String defCompat = JsonUtils.asString(root, "defaultCompatibility");
            if (defCompat != null) {
                defaultCompatibility = CompatibilityMode.valueOf(defCompat);
            }
            if (root.get("subjectCompatibility") instanceof Map<?, ?> map) {
                for (Map.Entry<?, ?> e : map.entrySet()) {
                    subjectCompatibility.put(
                            String.valueOf(e.getKey()),
                            CompatibilityMode.valueOf(String.valueOf(e.getValue()))
                    );
                }
            }
            List<Map<String, Object>> schemas = JsonUtils.asObjectList(root, "schemas");
            if (schemas != null) {
                for (Map<String, Object> item : schemas) {
                    int id = JsonUtils.asInt(item, "id");
                    String subject = JsonUtils.asString(item, "subject");
                    int version = JsonUtils.asInt(item, "version");
                    SchemaType type = SchemaType.valueOf(JsonUtils.asString(item, "schemaType"));
                    String raw = JsonUtils.asString(item, "rawSchema");
                    String canonical = JsonUtils.asString(item, "canonicalSchema");
                    long created = JsonUtils.asLong(item, "createdAtMs");

                    SchemaVersion sv = new SchemaVersion(id, subject, version, type, raw, canonical, created);
                    schemasById.put(id, sv);
                    schemasBySubject.computeIfAbsent(subject, k -> new CopyOnWriteArrayList<>()).add(sv);
                    if (id >= nextId.get()) {
                        nextId.set(id + 1);
                    }
                }
            }
            log.info("Loaded {} schemas from {}", schemasById.size(), target.getAbsolutePath());
        } catch (Exception e) {
            log.error("Failed to load schemas from {}", target.getAbsolutePath(), e);
        }
    }
}
