package io.pulsemq.client;

import io.pulsemq.common.JsonUtils;
import io.pulsemq.common.schema.CompatibilityMode;
import io.pulsemq.common.schema.JsonSchemaValidator;
import io.pulsemq.common.schema.SchemaConstants;
import io.pulsemq.common.schema.SchemaType;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * HTTP Schema Registry client with local schema caching and client-side payload pre-validation.
 */
public class SchemaRegistryClient {

    public record RegisteredSchema(int id, String subject, int version, SchemaType schemaType, String rawSchema) {}

    private final String baseUrl;
    private final HttpClient http;
    private final ConcurrentMap<Integer, RegisteredSchema> idCache = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, RegisteredSchema> latestSubjectCache = new ConcurrentHashMap<>();

    public SchemaRegistryClient(String gatewayBaseUrl) {
        this.baseUrl = gatewayBaseUrl.endsWith("/")
                ? gatewayBaseUrl.substring(0, gatewayBaseUrl.length() - 1)
                : gatewayBaseUrl;
        this.http = HttpClient.newHttpClient();
    }

    public RegisteredSchema register(String subject, String rawJsonSchema) throws Exception {
        String body = JsonUtils.toJson(Map.of("schemaType", SchemaType.JSON.name(), "schema", rawJsonSchema));
        HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + "/v1/schemas/subjects/" + enc(subject) + "/versions"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
        Map<String, Object> json = JsonUtils.parseObject(resp.body());
        if (resp.statusCode() == 409) {
            throw new IllegalStateException("Incompatible schema: " + JsonUtils.asString(json, "message"));
        }
        if (resp.statusCode() >= 400) {
            throw new IllegalArgumentException("Schema registration failed (" + resp.statusCode() + "): "
                    + JsonUtils.asString(json, "message"));
        }
        int id = JsonUtils.asInt(json, "id");
        int version = JsonUtils.asInt(json, "version");
        RegisteredSchema registered = new RegisteredSchema(id, subject, version, SchemaType.JSON, rawJsonSchema);
        idCache.put(id, registered);
        latestSubjectCache.put(subject, registered);
        return registered;
    }

    public void setCompatibility(String subject, CompatibilityMode mode) throws Exception {
        String body = JsonUtils.toJson(Map.of("compatibility", mode.name()));
        HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + "/v1/schemas/config/" + enc(subject)))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(body))
                .build();
        HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() >= 400) {
            throw new IllegalStateException("Failed to set compatibility: " + resp.body());
        }
    }

    public RegisteredSchema getById(int schemaId) throws Exception {
        RegisteredSchema cached = idCache.get(schemaId);
        if (cached != null) return cached;

        HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + "/v1/schemas/ids/" + schemaId)).GET().build();
        HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() == 404) {
            throw new IllegalArgumentException("Schema ID not found: " + schemaId);
        }
        if (resp.statusCode() >= 400) {
            throw new IllegalStateException("Failed to fetch schema ID " + schemaId + ": " + resp.body());
        }
        RegisteredSchema sv = parseSchemaResponse(JsonUtils.parseObject(resp.body()));
        idCache.put(schemaId, sv);
        return sv;
    }

    public RegisteredSchema getLatest(String subject) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(
                URI.create(baseUrl + "/v1/schemas/subjects/" + enc(subject) + "/versions/latest")).GET().build();
        HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() >= 400) {
            throw new IllegalStateException("Schema not found for subject " + subject + ": " + resp.body());
        }
        RegisteredSchema sv = parseSchemaResponse(JsonUtils.parseObject(resp.body()));
        idCache.put(sv.id(), sv);
        latestSubjectCache.put(subject, sv);
        return sv;
    }

    public boolean checkCompatibility(String subject, String version, String candidateSchema) throws Exception {
        String body = JsonUtils.toJson(Map.of("schema", candidateSchema));
        HttpRequest req = HttpRequest.newBuilder(
                        URI.create(baseUrl + "/v1/schemas/compatibility/subjects/" + enc(subject) + "/versions/" + enc(version)))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
        Map<String, Object> json = JsonUtils.parseObject(resp.body());
        return Boolean.TRUE.equals(json.get("isCompatible"));
    }

    /**
     * Validates a payload client-side against the cached or fetched latest schema for `<topic>-value`,
     * pins `pulse.schema.id` header on the ProducerRecord, and produces via PulseProducer.
     */
    public CompletableFuture<RecordMetadata> produceValidated(
            PulseProducer producer,
            String topic,
            String key,
            String jsonPayload
    ) throws Exception {
        String subject = SchemaConstants.valueSubject(topic);
        RegisteredSchema schema = latestSubjectCache.get(subject);
        if (schema == null) {
            schema = getLatest(subject);
        }
        JsonSchemaValidator.ValidationResult check = JsonSchemaValidator.validate(schema.rawSchema(), jsonPayload);
        if (!check.valid()) {
            throw new IllegalArgumentException("Client-side schema validation failed: " + check.errorMessage());
        }
        ProducerRecord rec = new ProducerRecord(topic, key, jsonPayload).withSchemaId(schema.id());
        return producer.send(rec);
    }

    private static RegisteredSchema parseSchemaResponse(Map<String, Object> json) {
        return new RegisteredSchema(
                JsonUtils.asInt(json, "id"),
                JsonUtils.asString(json, "subject"),
                JsonUtils.asInt(json, "version"),
                SchemaType.valueOf(JsonUtils.asString(json, "schemaType")),
                JsonUtils.asString(json, "schema")
        );
    }

    private static String enc(String s) {
        return URLEncoder.encode(s, StandardCharsets.UTF_8);
    }
}
