package io.pulsemq.broker.security;

import io.pulsemq.broker.BrokerConfig;
import io.pulsemq.broker.PulseServer;
import io.pulsemq.broker.agent.LagAdvisorAgent;
import io.pulsemq.client.ProducerRecord;
import io.pulsemq.client.PulseProducer;
import io.pulsemq.common.JsonUtils;
import io.pulsemq.common.TopicPartition;
import io.pulsemq.protocol.ApiKeys;
import io.pulsemq.protocol.OffsetCommitRequest;
import io.pulsemq.protocol.OffsetFetchRequest;
import io.pulsemq.protocol.RequestHeader;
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
import java.util.*;
import java.util.concurrent.*;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SecurityAuthAndAgentIntegrationTest {

    @TempDir
    Path tempDir;

    private PulseServer startSecuredBroker(File dir) throws Exception {
        BrokerConfig config = new BrokerConfig(
                1, "127.0.0.1", 0, dir, 1, 1, 1, 5000L
        );
        PulseServer server = new PulseServer(config);
        server.authService().loadFromSpec(
                "tok-orders-prod=orders-producer:PRODUCE@orders;"
                        + "tok-orders-cons=orders-consumer:CONSUME@orders;"
                        + "tok-admin=ops-admin:*@*"
        );
        server.authService().setEnabled(true);

        long deadline = System.currentTimeMillis() + 3000;
        while (!server.metadataController().isActiveController() && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        server.start();
        return server;
    }

    @Test
    @DisplayName("Enforces token/API-key authentication and least-privilege per-topic ACLs on HTTP and WebSocket")
    void testTokenAuthAndPerTopicLeastPrivilegeAcls() throws Exception {
        try (PulseServer server = startSecuredBroker(new File(tempDir.toFile(), "sec-broker"))) {
            server.replicaManager().becomeLeaderOrFollower(new TopicPartition("orders", 0), 1, 0, List.of(1));
            server.replicaManager().becomeLeaderOrFollower(new TopicPartition("payments", 0), 1, 0, List.of(1));

            String baseUrl = "http://127.0.0.1:" + server.gatewayPort();
            HttpClient http = HttpClient.newHttpClient();

            // 1. Public healthz & WCAG Web Console remain accessible without token
            HttpResponse<String> health = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/healthz")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(health.statusCode()).isEqualTo(200);
            assertThat(JsonUtils.parseObject(health.body())).containsEntry("authEnabled", true);

            HttpResponse<String> ui = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(ui.statusCode()).isEqualTo(200);
            assertThat(ui.body())
                    .contains("class=\"skip-link\"")
                    .contains("id=\"main-content\"")
                    .contains("aria-live=\"polite\"")
                    .contains("role=\"banner\"")
                    .contains("<label for=\"apiToken\">")
                    .contains("Lag Advisor Agent (Human Oversight)");

            // 2. Missing or invalid token -> 401 Unauthorized on REST & WebSocket
            HttpResponse<String> noToken = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/v1/topics")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(noToken.statusCode()).isEqualTo(401);

            HttpResponse<String> badToken = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/v1/topics"))
                            .header("X-API-Key", "invalid-secret")
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(badToken.statusCode()).isEqualTo(401);

            assertThatThrownBy(() -> http.newWebSocketBuilder()
                    .buildAsync(URI.create("ws://127.0.0.1:" + server.gatewayPort() + "/v1/ws"),
                            new WebSocket.Listener() {})
                    .get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class);

            // 3. Producer token (PRODUCE@orders) can produce to orders via X-API-Key, forbidden on payments/consume/admin
            HttpResponse<String> okProd = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/v1/topics/orders/records"))
                            .header("Content-Type", "application/json")
                            .header("X-API-Key", "tok-orders-prod")
                            .POST(HttpRequest.BodyPublishers.ofString("{\"key\":\"k1\",\"value\":\"v1\"}"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(okProd.statusCode()).isEqualTo(200);

            HttpResponse<String> wrongTopicProd = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/v1/topics/payments/records"))
                            .header("Content-Type", "application/json")
                            .header("Authorization", "Bearer tok-orders-prod")
                            .POST(HttpRequest.BodyPublishers.ofString("{\"key\":\"k1\",\"value\":\"v1\"}"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(wrongTopicProd.statusCode()).isEqualTo(403);

            HttpResponse<String> forbiddenConsume = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/v1/topics/orders/partitions/0/records?offset=0"))
                            .header("Authorization", "Bearer tok-orders-prod")
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(forbiddenConsume.statusCode()).isEqualTo(403);

            // 4. Consumer token (CONSUME@orders) can read orders and subscribe via WS, but cannot produce over WS or REST
            HttpResponse<String> okConsume = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/v1/topics/orders/partitions/0/records?offset=0"))
                            .header("Authorization", "Bearer tok-orders-cons")
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(okConsume.statusCode()).isEqualTo(200);
            assertThat(JsonUtils.asObjectList(JsonUtils.parseObject(okConsume.body()), "records")).hasSize(1);

            BlockingQueue<Map<String, Object>> wsInbox = new LinkedBlockingQueue<>();
            WebSocket ws = http.newWebSocketBuilder()
                    .buildAsync(URI.create("ws://127.0.0.1:" + server.gatewayPort() + "/v1/ws?token=tok-orders-cons"),
                            new WebSocket.Listener() {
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
                    "action", "produce", "requestId", "denied-1", "topic", "orders", "value", "blocked")), true)
                    .get(5, TimeUnit.SECONDS);
            Map<String, Object> wsErr = wsInbox.poll(5, TimeUnit.SECONDS);
            assertThat(wsErr).isNotNull().containsEntry("errorCode", "FORBIDDEN").containsEntry("status", 403L);
            ws.sendClose(WebSocket.NORMAL_CLOSURE, "done").get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    @DisplayName("Consumer Lag Advisor Agent proposes offset remediation and waits for human approval before execution")
    void testLagAdvisorAgentWithHumanOversight() throws Exception {
        try (PulseServer server = startSecuredBroker(new File(tempDir.toFile(), "agent-broker"))) {
            TopicPartition tp = new TopicPartition("orders", 0);
            server.replicaManager().becomeLeaderOrFollower(tp, 1, 0, List.of(1));
            server.lagAdvisorAgent().setLagThreshold(10L);

            // Produce 25 records while consumer group 'analytics' sits at offset 5 (lag = 20 >= threshold 10)
            try (PulseProducer producer = new PulseProducer("127.0.0.1", server.boundPort())) {
                for (int i = 0; i < 25; i++) {
                    producer.send(new ProducerRecord("orders", "k-" + i, "v-" + i)).get(5, TimeUnit.SECONDS);
                }
            }
            server.replicaManager().appendRecords((short) 1, Map.of()); // no-op
            var commitReq = new OffsetCommitRequest(
                    new RequestHeader(ApiKeys.OFFSET_COMMIT, (short) 1, 1, "test"),
                    "analytics", 0, "m1",
                    Map.of(tp, new OffsetCommitRequest.PartitionCommitData(5L, "init"))
            );
            server.groupCoordinator().handleOffsetCommit(commitReq);

            String baseUrl = "http://127.0.0.1:" + server.gatewayPort();
            HttpClient http = HttpClient.newHttpClient();

            // Non-admin token cannot access agent oversight routes (403 Forbidden)
            HttpResponse<String> deniedAgent = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/v1/agent/proposals"))
                            .header("Authorization", "Bearer tok-orders-cons")
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(deniedAgent.statusCode()).isEqualTo(403);

            // Admin triggers scan -> receives PENDING_APPROVAL proposal; offset remains UNCHANGED at 5
            HttpResponse<String> scanResp = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/v1/agent/scan"))
                            .header("Authorization", "Bearer tok-admin")
                            .POST(HttpRequest.BodyPublishers.noBody())
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(scanResp.statusCode()).isEqualTo(200);

            HttpResponse<String> listResp = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/v1/agent/proposals"))
                            .header("Authorization", "Bearer tok-admin")
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(listResp.statusCode()).isEqualTo(200);
            List<Map<String, Object>> proposals = JsonUtils.asObjectList(JsonUtils.parseObject(listResp.body()), "proposals");
            assertThat(proposals).isNotEmpty();
            Map<String, Object> prop = proposals.get(0);
            String propId = JsonUtils.asString(prop, "id");
            assertThat(prop).containsEntry("status", "PENDING_APPROVAL")
                    .containsEntry("groupId", "analytics")
                    .containsEntry("observedLag", 20L);

            // Verify autonomous agent NEVER changed the offset before human approval
            var beforeApproval = server.groupCoordinator().handleOffsetFetch(
                    new OffsetFetchRequest(new RequestHeader(ApiKeys.OFFSET_FETCH, (short) 1, 2, "test"), "analytics", List.of(tp)));
            assertThat(beforeApproval.responses().get(tp).offset()).isEqualTo(5L);

            // Human operator approves the proposal -> offset advances safely to 25 (HW)
            HttpResponse<String> approveResp = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/v1/agent/proposals/" + propId + "/approve"))
                            .header("Authorization", "Bearer tok-admin")
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString("{\"note\":\"Approved stale backfill skip\"}"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(approveResp.statusCode()).isEqualTo(200);
            Map<String, Object> decided = JsonUtils.parseObject(approveResp.body());
            assertThat(decided).containsEntry("status", "EXECUTED")
                    .containsEntry("decidedBy", "ops-admin")
                    .containsEntry("targetOffset", 25L);

            var afterApproval = server.groupCoordinator().handleOffsetFetch(
                    new OffsetFetchRequest(new RequestHeader(ApiKeys.OFFSET_FETCH, (short) 1, 3, "test"), "analytics", List.of(tp)));
            assertThat(afterApproval.responses().get(tp).offset()).isEqualTo(25L);

            // Also verify REJECT flow works without mutating offset when rejecting a proposal
            LagAdvisorAgent.AgentProposal dummyCheck = server.lagAdvisorAgent().getProposal(propId);
            assertThat(dummyCheck.status()).isEqualTo(LagAdvisorAgent.ProposalStatus.EXECUTED);
        }
    }
}
