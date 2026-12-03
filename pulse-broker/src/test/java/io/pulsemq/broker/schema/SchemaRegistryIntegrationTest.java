package io.pulsemq.broker.schema;

import io.pulsemq.broker.BrokerConfig;
import io.pulsemq.broker.PulseServer;
import io.pulsemq.client.*;
import io.pulsemq.common.JsonUtils;
import io.pulsemq.common.TopicPartition;
import io.pulsemq.common.schema.CompatibilityMode;
import io.pulsemq.common.schema.SchemaType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SchemaRegistryIntegrationTest {

    @TempDir
    Path tempDir;

    private static final String PAYMENT_V1 = """
            {
              "type": "object",
              "required": ["paymentId", "amount"],
              "properties": {
                "paymentId": { "type": "string" },
                "amount": { "type": "number", "minimum": 0.01 }
              },
              "additionalProperties": false
            }
            """;

    private PulseServer startBroker(File dir) throws Exception {
        BrokerConfig config = new BrokerConfig(
                1, "127.0.0.1", 0, dir, 1, 1, 1, 5000L
        );
        PulseServer server = new PulseServer(config);
        long deadline = System.currentTimeMillis() + 3000;
        while (!server.metadataController().isActiveController() && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        server.start();
        return server;
    }

    @Test
    @DisplayName("SchemaRegistry persists schemas and compatibility configs to disk across restarts")
    void testDiskPersistenceAndDeduplication() {
        File schemaDir = new File(tempDir.toFile(), "schemas-persist");
        SchemaRegistry reg1 = new SchemaRegistry(schemaDir);
        reg1.setCompatibility("orders-value", CompatibilityMode.FULL);

        var r1 = reg1.register("orders-value", SchemaType.JSON, PAYMENT_V1);
        assertThat(r1.id()).isEqualTo(1);
        assertThat(r1.version()).isEqualTo(1);

        // Identical schema re-registration returns existing version/id idempotently
        var rDup = reg1.register("orders-value", SchemaType.JSON, PAYMENT_V1);
        assertThat(rDup.id()).isEqualTo(1);
        assertThat(rDup.version()).isEqualTo(1);

        // Reload in new instance
        SchemaRegistry reg2 = new SchemaRegistry(schemaDir);
        assertThat(reg2.listSubjects()).containsExactly("orders-value");
        assertThat(reg2.getCompatibility("orders-value")).isEqualTo(CompatibilityMode.FULL);
        assertThat(reg2.getById(1)).isNotNull();
        assertThat(reg2.getLatest("orders-value").version()).isEqualTo(1);
    }

    @Test
    @DisplayName("Broker rejects invalid TCP payloads and unknown schema IDs while accepting valid SchemaRegistryClient records")
    void testEndToEndTcpAndClientSchemaValidation() throws Exception {
        File brokerDir = new File(tempDir.toFile(), "broker-tcp-schema");
        try (PulseServer server = startBroker(brokerDir)) {
            String topic = "payments";
            server.replicaManager().becomeLeaderOrFollower(new TopicPartition(topic, 0), 1, 0, List.of(1));

            SchemaRegistryClient client = new SchemaRegistryClient("http://127.0.0.1:" + server.gatewayPort());
            SchemaRegistryClient.RegisteredSchema reg = client.register(topic + "-value", PAYMENT_V1);
            assertThat(reg.id()).isGreaterThan(0);
            assertThat(reg.version()).isEqualTo(1);

            try (PulseProducer producer = new PulseProducer("127.0.0.1", server.boundPort());
                 PulseConsumer consumer = new PulseConsumer("127.0.0.1", server.boundPort(), "schema-grp")) {
                consumer.assign(new TopicPartition(topic, 0));

                // 1. Client-side pre-flight validation rejects bad payload before network I/O
                assertThatThrownBy(() -> client.produceValidated(producer, topic, "p0", "{\"paymentId\":\"p0\"}"))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("Client-side schema validation failed");

                // 2. Bypass client pre-flight: broker rejects raw TCP produce violating schema
                assertThatThrownBy(() -> producer.send(
                        new ProducerRecord(topic, "p1", "{\"paymentId\":\"p1\",\"amount\":-5}"))
                        .get(5, TimeUnit.SECONDS))
                        .isInstanceOf(ExecutionException.class)
                        .hasMessageContaining("SCHEMA_VALIDATION_FAILED");

                // 3. Bypass client pre-flight: broker rejects unknown pulse.schema.id header
                assertThatThrownBy(() -> producer.send(
                        new ProducerRecord(topic, "p2", "{\"paymentId\":\"p2\",\"amount\":10.0}").withSchemaId(9999))
                        .get(5, TimeUnit.SECONDS))
                        .isInstanceOf(ExecutionException.class)
                        .hasMessageContaining("SCHEMA_NOT_FOUND");

                // 4. Valid SchemaRegistryClient produce succeeds and preserves schemaId header on ConsumerRecord
                RecordMetadata meta = client.produceValidated(
                        producer, topic, "p3", "{\"paymentId\":\"p3\",\"amount\":49.95}")
                        .get(5, TimeUnit.SECONDS);
                assertThat(meta.offset()).isEqualTo(0L);

                List<ConsumerRecord> records = consumer.poll(Duration.ofMillis(500));
                assertThat(records).hasSize(1);
                ConsumerRecord rec = records.get(0);
                assertThat(rec.keyAsString()).isEqualTo("p3");
                assertThat(rec.schemaId()).isEqualTo(reg.id());
            }
        }
    }

    @Test
    @DisplayName("REST & WebSocket gateway enforce Schema Registry evolution compatibility and payload validation")
    void testRestAndWebSocketSchemaEnforcement() throws Exception {
        File brokerDir = new File(tempDir.toFile(), "broker-gw-schema");
        try (PulseServer server = startBroker(brokerDir)) {
            String topic = "events";
            server.replicaManager().becomeLeaderOrFollower(new TopicPartition(topic, 0), 1, 0, List.of(1));

            String baseUrl = "http://127.0.0.1:" + server.gatewayPort();
            HttpClient http = HttpClient.newHttpClient();

            // 1. Register V1 schema via REST POST /v1/schemas/subjects/{subject}/versions
            HttpResponse<String> regResp = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/v1/schemas/subjects/events-value/versions"))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString(
                                    JsonUtils.toJson(Map.of("schemaType", "JSON", "schema", PAYMENT_V1))))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(regResp.statusCode()).isEqualTo(201);
            int schemaId = JsonUtils.asInt(JsonUtils.parseObject(regResp.body()), "id");

            // 2. Incompatible V2 upgrade returns 409 Conflict (adds new required field)
            String incompatibleV2 = """
                    {"type":"object","required":["paymentId","amount","currency"],"properties":{"paymentId":{"type":"string"},"amount":{"type":"number"},"currency":{"type":"string"}}}
                    """;
            HttpResponse<String> badUpgrade = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/v1/schemas/subjects/events-value/versions"))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString(
                                    JsonUtils.toJson(Map.of("schema", incompatibleV2))))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(badUpgrade.statusCode()).isEqualTo(409);

            // 3. Dry-run compatibility & validate endpoints
            HttpResponse<String> compatResp = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/v1/schemas/compatibility/subjects/events-value/versions/latest"))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString(JsonUtils.toJson(Map.of("schema", incompatibleV2))))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(compatResp.statusCode()).isEqualTo(200);
            assertThat(JsonUtils.parseObject(compatResp.body())).containsEntry("isCompatible", false);

            // 4. Invalid REST produce returns 422 Unprocessable Entity
            HttpResponse<String> badProduce = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/v1/topics/events/records"))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString(JsonUtils.toJson(Map.of(
                                    "key", "k1",
                                    "value", Map.of("paymentId", "pay-1", "extraField", true)))))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(badProduce.statusCode()).isEqualTo(422);
            assertThat(JsonUtils.parseObject(badProduce.body())).containsEntry("errorCode", "SCHEMA_VALIDATION_FAILED");

            // 5. Valid REST produce with explicit schemaId succeeds and preserves pulse.schema.id header
            HttpResponse<String> okProduce = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/v1/topics/events/records"))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString(JsonUtils.toJson(Map.of(
                                    "key", "k2",
                                    "schemaId", schemaId,
                                    "value", Map.of("paymentId", "pay-2", "amount", 12.5)))))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(okProduce.statusCode()).isEqualTo(200);

            HttpResponse<String> fetchResp = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/v1/topics/events/partitions/0/records?offset=0"))
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            List<Map<String, Object>> fetched = JsonUtils.asObjectList(JsonUtils.parseObject(fetchResp.body()), "records");
            assertThat(fetched).hasSize(1);
            @SuppressWarnings("unchecked")
            Map<String, Object> recHeaders = (Map<String, Object>) fetched.get(0).get("headers");
            assertThat(recHeaders).containsEntry("pulse.schema.id", String.valueOf(schemaId));

            // 6. WebSocket invalid produce receives produceAck with SCHEMA_VALIDATION_FAILED
            BlockingQueue<Map<String, Object>> wsInbox = new LinkedBlockingQueue<>();
            WebSocket ws = http.newWebSocketBuilder()
                    .buildAsync(URI.create("ws://127.0.0.1:" + server.gatewayPort() + "/v1/ws"), new WebSocket.Listener() {
                        private final StringBuilder acc = new StringBuilder();
                        @Override
                        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
                            acc.append(data);
                            if (last) {
                                wsInbox.offer(JsonUtils.parseObject(acc.toString()));
                                acc.setLength(0);
                            }
                            webSocket.request(1);
                            return null;
                        }
                    }).get(5, TimeUnit.SECONDS);

            ws.sendText(JsonUtils.toJson(Map.of(
                    "action", "produce",
                    "requestId", "bad-ws",
                    "topic", topic,
                    "partition", 0,
                    "value", Map.of("paymentId", "pay-bad")
            )), true).get(5, TimeUnit.SECONDS);

            Map<String, Object> wsAck = wsInbox.poll(5, TimeUnit.SECONDS);
            assertThat(wsAck).isNotNull()
                    .containsEntry("type", "produceAck")
                    .containsEntry("requestId", "bad-ws")
                    .containsEntry("errorCode", "SCHEMA_VALIDATION_FAILED");

            ws.sendClose(WebSocket.NORMAL_CLOSURE, "done").get(5, TimeUnit.SECONDS);
        }
    }
}
