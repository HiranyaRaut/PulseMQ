package io.pulsemq.broker.gateway;

import io.pulsemq.broker.BrokerConfig;
import io.pulsemq.broker.PulseServer;
import io.pulsemq.client.ConsumerRecord;
import io.pulsemq.client.ProducerRecord;
import io.pulsemq.client.PulseConsumer;
import io.pulsemq.client.PulseProducer;
import io.pulsemq.common.JsonUtils;
import io.pulsemq.common.TopicPartition;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedReader;
import java.io.File;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;

import static org.assertj.core.api.Assertions.assertThat;

class HttpGatewayServerIntegrationTest {

    @TempDir
    Path tempDir;

    private PulseServer startSingleBroker() throws Exception {
        BrokerConfig config = new BrokerConfig(
                1, "127.0.0.1", 0, new File(tempDir.toFile(), "broker-gw"),
                1, 1, 1, 5000L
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
    @DisplayName("REST API: health, topic CRUD, batch produce/fetch, consumer offsets, and web console")
    void testRestTopicLifecycleProduceConsumeAndOffsets() throws Exception {
        try (PulseServer server = startSingleBroker()) {
            String baseUrl = "http://127.0.0.1:" + server.gatewayPort();
            HttpClient http = HttpClient.newHttpClient();

            // 1. Web Console HTML & Health
            HttpResponse<String> uiResp = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(uiResp.statusCode()).isEqualTo(200);
            assertThat(uiResp.body()).contains("PulseMQ HTTP &amp; WebSocket Gateway");

            HttpResponse<String> healthResp = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/health")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(healthResp.statusCode()).isEqualTo(200);
            Map<String, Object> health = JsonUtils.parseObject(healthResp.body());
            assertThat(health).containsEntry("status", "UP");

            // 2. Create topic via REST
            String createBody = JsonUtils.toJson(Map.of("name", "rest-orders", "partitions", 2, "replicationFactor", 1));
            HttpResponse<String> createResp = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/v1/topics"))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString(createBody))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(createResp.statusCode()).isEqualTo(201);

            // 3. List topics via REST
            HttpResponse<String> listResp = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/v1/topics")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(listResp.statusCode()).isEqualTo(200);
            Map<String, Object> listJson = JsonUtils.parseObject(listResp.body());
            assertThat(JsonUtils.asObjectList(listJson, "topics"))
                    .anyMatch(t -> "rest-orders".equals(t.get("name")));

            // 4. Produce batch via REST
            String prodBody = JsonUtils.toJson(Map.of("records", List.of(
                    Map.of("partition", 0, "key", "k0", "value", "v0"),
                    Map.of("partition", 0, "key", "k1", "value", "v1"),
                    Map.of("partition", 1, "key", "k2", "value", "v2")
            )));
            HttpResponse<String> prodResp = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/v1/topics/rest-orders/records"))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString(prodBody))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(prodResp.statusCode()).isEqualTo(200);

            // 5. Fetch records via REST
            HttpResponse<String> fetchResp = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/v1/topics/rest-orders/partitions/0/records?offset=0"))
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(fetchResp.statusCode()).isEqualTo(200);
            Map<String, Object> fetchJson = JsonUtils.parseObject(fetchResp.body());
            List<Map<String, Object>> recs = JsonUtils.asObjectList(fetchJson, "records");
            assertThat(recs).hasSize(2);
            assertThat(recs.get(0)).containsEntry("key", "k0").containsEntry("value", "v0");
            assertThat(recs.get(1)).containsEntry("key", "k1").containsEntry("value", "v1");
            assertThat(JsonUtils.asLong(fetchJson, "nextOffset")).isEqualTo(2L);

            // 6. Native TCP consumer can read REST-produced records
            try (PulseConsumer tcpConsumer = new PulseConsumer("127.0.0.1", server.boundPort(), "tcp-check")) {
                tcpConsumer.assign(new TopicPartition("rest-orders", 1));
                List<ConsumerRecord> tcpRecs = tcpConsumer.poll(Duration.ofMillis(500));
                assertThat(tcpRecs).hasSize(1);
                assertThat(tcpRecs.get(0).keyAsString()).isEqualTo("k2");
                assertThat(tcpRecs.get(0).valueAsString()).isEqualTo("v2");
            }

            // 7. Consumer offset commit & fetch via REST
            String commitBody = JsonUtils.toJson(Map.of("topic", "rest-orders", "partition", 0, "offset", 2L));
            HttpResponse<String> commitResp = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/v1/consumers/web-grp/offsets"))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString(commitBody))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(commitResp.statusCode()).isEqualTo(200);

            HttpResponse<String> offFetchResp = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/v1/consumers/web-grp/offsets?topic=rest-orders&partition=0"))
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(offFetchResp.statusCode()).isEqualTo(200);
            assertThat(JsonUtils.asLong(JsonUtils.parseObject(offFetchResp.body()), "offset")).isEqualTo(2L);

            // 8. Delete topic via REST
            HttpResponse<String> delResp = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/v1/topics/rest-orders")).DELETE().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(delResp.statusCode()).isEqualTo(200);
        }
    }

    @Test
    @DisplayName("REST API respects READ_COMMITTED isolation over transactional streams")
    void testRestReadCommittedIsolation() throws Exception {
        try (PulseServer server = startSingleBroker()) {
            String topic = "gw-tx-stream";
            server.replicaManager().becomeLeaderOrFollower(new TopicPartition(topic, 0), 1, 0, List.of(1));

            String baseUrl = "http://127.0.0.1:" + server.gatewayPort();
            HttpClient http = HttpClient.newHttpClient();

            try (PulseProducer producer = new PulseProducer("127.0.0.1", server.boundPort(), "tx-gw-client", "tx-gw-1")) {
                producer.initTransactions();

                // Aborted txn
                producer.beginTransaction();
                producer.send(new ProducerRecord(topic, "bad-k", "bad-v")).get(5, TimeUnit.SECONDS);
                producer.abortTransaction();

                // Uncommitted txn in flight
                producer.beginTransaction();
                producer.send(new ProducerRecord(topic, "good-k", "good-v")).get(5, TimeUnit.SECONDS);

                HttpResponse<String> beforeCommit = http.send(
                        HttpRequest.newBuilder(URI.create(baseUrl + "/v1/topics/" + topic + "/partitions/0/records?offset=0&isolation=READ_COMMITTED"))
                                .GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                assertThat(JsonUtils.asObjectList(JsonUtils.parseObject(beforeCommit.body()), "records")).isEmpty();

                producer.commitTransaction();

                HttpResponse<String> afterCommit = http.send(
                        HttpRequest.newBuilder(URI.create(baseUrl + "/v1/topics/" + topic + "/partitions/0/records?offset=0&isolation=READ_COMMITTED"))
                                .GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                List<Map<String, Object>> recs = JsonUtils.asObjectList(JsonUtils.parseObject(afterCommit.body()), "records");
                assertThat(recs).hasSize(1);
                assertThat(recs.get(0)).containsEntry("key", "good-k").containsEntry("value", "good-v");
            }
        }
    }

    @Test
    @DisplayName("Server-Sent Events (SSE) streams records live over HTTP chunked encoding")
    void testSseLiveStreaming() throws Exception {
        try (PulseServer server = startSingleBroker()) {
            String topic = "sse-stream";
            server.replicaManager().becomeLeaderOrFollower(new TopicPartition(topic, 0), 1, 0, List.of(1));

            String baseUrl = "http://127.0.0.1:" + server.gatewayPort();
            HttpClient http = HttpClient.newHttpClient();

            HttpResponse<InputStream> sseResp = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/v1/topics/" + topic + "/partitions/0/stream?offset=0"))
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofInputStream());
            assertThat(sseResp.statusCode()).isEqualTo(200);
            assertThat(sseResp.headers().firstValue("Content-Type").orElse("")).contains("text/event-stream");

            List<Map<String, Object>> received = new CopyOnWriteArrayList<>();
            CompletableFuture<Void> readerDone = CompletableFuture.runAsync(() -> {
                try (BufferedReader br = new BufferedReader(new InputStreamReader(sseResp.body(), StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = br.readLine()) != null) {
                        if (line.startsWith("data: ")) {
                            received.add(JsonUtils.parseObject(line.substring("data: ".length())));
                            if (received.size() >= 3) break;
                        }
                    }
                } catch (Exception ignored) {}
            });

            // Produce 3 records asynchronously via native TCP PulseProducer
            try (PulseProducer producer = new PulseProducer("127.0.0.1", server.boundPort())) {
                for (int i = 0; i < 3; i++) {
                    producer.send(new ProducerRecord(topic, "sse-k-" + i, "sse-v-" + i)).get(5, TimeUnit.SECONDS);
                }
            }

            readerDone.get(5, TimeUnit.SECONDS);
            assertThat(received).hasSize(3);
            for (int i = 0; i < 3; i++) {
                assertThat(received.get(i)).containsEntry("key", "sse-k-" + i).containsEntry("value", "sse-v-" + i);
            }
        }
    }

    @Test
    @DisplayName("WebSocket /v1/ws supports bidirectional produce, acks, and live subscription push")
    void testWebSocketProduceAndSubscribe() throws Exception {
        try (PulseServer server = startSingleBroker()) {
            String topic = "ws-stream";
            server.replicaManager().becomeLeaderOrFollower(new TopicPartition(topic, 0), 1, 0, List.of(1));

            BlockingQueue<Map<String, Object>> inbox = new LinkedBlockingQueue<>();
            HttpClient http = HttpClient.newHttpClient();

            WebSocket ws = http.newWebSocketBuilder()
                    .buildAsync(URI.create("ws://127.0.0.1:" + server.gatewayPort() + "/v1/ws"), new WebSocket.Listener() {
                        private final StringBuilder acc = new StringBuilder();

                        @Override
                        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
                            acc.append(data);
                            if (last) {
                                inbox.offer(JsonUtils.parseObject(acc.toString()));
                                acc.setLength(0);
                            }
                            webSocket.request(1);
                            return null;
                        }
                    }).get(5, TimeUnit.SECONDS);

            // 1. Ping/Pong
            ws.sendText(JsonUtils.toJson(Map.of("action", "ping")), true).get(5, TimeUnit.SECONDS);
            Map<String, Object> pong = inbox.poll(5, TimeUnit.SECONDS);
            assertThat(pong).isNotNull().containsEntry("type", "pong");

            // 2. Subscribe
            ws.sendText(JsonUtils.toJson(Map.of("action", "subscribe", "topic", topic, "partition", 0, "offset", 0)), true)
                    .get(5, TimeUnit.SECONDS);
            Map<String, Object> subAck = inbox.poll(5, TimeUnit.SECONDS);
            assertThat(subAck).isNotNull().containsEntry("type", "subscribed");

            // 3. Produce over the same WebSocket
            ws.sendText(JsonUtils.toJson(Map.of(
                    "action", "produce",
                    "requestId", "req-99",
                    "topic", topic,
                    "partition", 0,
                    "key", "ws-key",
                    "value", "ws-hello"
            )), true).get(5, TimeUnit.SECONDS);

            // Collect both produceAck and pushed record (order may interleave between ack and push)
            Map<String, Object> produceAck = null;
            Map<String, Object> pushedRecord = null;
            long deadline = System.currentTimeMillis() + 5000;
            while ((produceAck == null || pushedRecord == null) && System.currentTimeMillis() < deadline) {
                Map<String, Object> msg = inbox.poll(500, TimeUnit.MILLISECONDS);
                if (msg == null) continue;
                if ("produceAck".equals(msg.get("type"))) {
                    produceAck = msg;
                } else if ("record".equals(msg.get("type"))) {
                    pushedRecord = msg;
                }
            }

            assertThat(produceAck).isNotNull()
                    .containsEntry("requestId", "req-99")
                    .containsEntry("baseOffset", 0L)
                    .containsEntry("errorCode", "NONE");
            assertThat(pushedRecord).isNotNull()
                    .containsEntry("topic", topic)
                    .containsEntry("offset", 0L)
                    .containsEntry("key", "ws-key")
                    .containsEntry("value", "ws-hello");

            ws.sendClose(WebSocket.NORMAL_CLOSURE, "done").get(5, TimeUnit.SECONDS);
        }
    }
}
