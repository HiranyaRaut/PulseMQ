package io.pulsemq.broker.gateway;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.http.*;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketServerProtocolHandler;
import io.pulsemq.broker.BrokerConfig;
import io.pulsemq.broker.GroupCoordinator;
import io.pulsemq.broker.ReplicaManager;
import io.pulsemq.broker.agent.LagAdvisorAgent;
import io.pulsemq.broker.metrics.BrokerMetrics;
import io.pulsemq.broker.schema.SchemaRegistry;
import io.pulsemq.broker.schema.SchemaVersion;
import io.pulsemq.broker.security.GatewayAuthService;
import io.pulsemq.broker.security.Permission;
import io.pulsemq.common.ErrorCode;
import io.pulsemq.common.Header;
import io.pulsemq.common.IsolationLevel;
import io.pulsemq.common.JsonUtils;
import io.pulsemq.common.Record;
import io.pulsemq.common.RecordBatch;
import io.pulsemq.common.TopicPartition;
import io.pulsemq.common.schema.CompatibilityMode;
import io.pulsemq.common.schema.JsonSchemaValidator;
import io.pulsemq.common.schema.SchemaConstants;
import io.pulsemq.common.schema.SchemaType;
import io.pulsemq.consensus.ClusterMetadataController;
import io.pulsemq.consensus.MetadataImage;
import io.pulsemq.protocol.*;
import io.pulsemq.storage.PartitionLog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URLDecoder;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

/**
 * Netty channel handler serving REST JSON APIs, Server-Sent Events (SSE),
 * WebSocket bidirectional streaming, and the built-in HTML Web Console.
 */
public class HttpGatewayHandler extends SimpleChannelInboundHandler<Object> {

    private static final Logger log = LoggerFactory.getLogger(HttpGatewayHandler.class);
    private static final Pattern VALID_TOPIC_PATTERN = Pattern.compile("^[a-zA-Z0-9._-]{1,249}$");

    private final BrokerConfig config;
    private final ReplicaManager replicaManager;
    private final GroupCoordinator groupCoordinator;
    private final ClusterMetadataController metadataController;
    private final BrokerMetrics metrics;
    private final SchemaRegistry schemaRegistry;
    private final GatewayAuthService authService;
    private final LagAdvisorAgent lagAdvisorAgent;
    private final ExecutorService executor;
    private final AtomicInteger activeWebSockets;
    private final AtomicInteger activeSseStreams;
    private final AtomicBoolean serverRunning;
    private final int gatewayPort;

    private final Map<TopicPartition, AtomicBoolean> wsSubscriptions = new ConcurrentHashMap<>();
    private volatile boolean isWebSocket = false;
    private volatile AtomicBoolean activeSseFlag = null;

    public HttpGatewayHandler(
            BrokerConfig config,
            ReplicaManager replicaManager,
            GroupCoordinator groupCoordinator,
            ClusterMetadataController metadataController,
            BrokerMetrics metrics,
            SchemaRegistry schemaRegistry,
            GatewayAuthService authService,
            LagAdvisorAgent lagAdvisorAgent,
            ExecutorService executor,
            AtomicInteger activeWebSockets,
            AtomicInteger activeSseStreams,
            AtomicBoolean serverRunning,
            int gatewayPort
    ) {
        this.config = config;
        this.replicaManager = replicaManager;
        this.groupCoordinator = groupCoordinator;
        this.metadataController = metadataController;
        this.metrics = metrics;
        this.schemaRegistry = schemaRegistry;
        this.authService = authService;
        this.lagAdvisorAgent = lagAdvisorAgent;
        this.executor = executor;
        this.activeWebSockets = activeWebSockets;
        this.activeSseStreams = activeSseStreams;
        this.serverRunning = serverRunning;
        this.gatewayPort = gatewayPort;
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
        if (evt instanceof WebSocketServerProtocolHandler.HandshakeComplete) {
            isWebSocket = true;
            activeWebSockets.incrementAndGet();
            log.debug("WebSocket client connected: {}", ctx.channel().remoteAddress());
        }
        super.userEventTriggered(ctx, evt);
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        if (isWebSocket) {
            activeWebSockets.decrementAndGet();
        }
        for (AtomicBoolean flag : wsSubscriptions.values()) {
            flag.set(false);
        }
        wsSubscriptions.clear();
        if (activeSseFlag != null) {
            activeSseFlag.set(false);
        }
        super.channelInactive(ctx);
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, Object msg) {
        if (msg instanceof FullHttpRequest req) {
            FullHttpRequest retained = req.retainedDuplicate();
            executor.submit(() -> {
                try {
                    handleHttpRequest(ctx, retained);
                } catch (Throwable t) {
                    log.error("Unhandled gateway HTTP error", t);
                    sendJsonError(ctx, HttpResponseStatus.INTERNAL_SERVER_ERROR, t.getMessage());
                } finally {
                    retained.release();
                }
            });
        } else if (msg instanceof TextWebSocketFrame frame) {
            String text = frame.text();
            executor.submit(() -> {
                try {
                    handleWebSocketText(ctx, text);
                } catch (Throwable t) {
                    log.error("Unhandled WebSocket message error", t);
                    sendWsJson(ctx, Map.of(
                            "type", "error",
                            "message", t.getMessage() != null ? t.getMessage() : t.getClass().getSimpleName()
                    ));
                }
            });
        } else if (msg instanceof WebSocketFrame) {
            log.debug("Ignored non-text WebSocket frame: {}", msg.getClass().getSimpleName());
        }
    }

    private void handleHttpRequest(ChannelHandlerContext ctx, FullHttpRequest req) {
        if (req.method() == HttpMethod.OPTIONS) {
            FullHttpResponse resp = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.NO_CONTENT);
            addCorsHeaders(resp.headers());
            ctx.writeAndFlush(resp);
            return;
        }

        QueryStringDecoder qsd = new QueryStringDecoder(req.uri());
        String path = qsd.path();
        Map<String, List<String>> params = qsd.parameters();
        HttpMethod method = req.method();

        if (method == HttpMethod.GET && ("/".equals(path) || "/ui".equals(path))) {
            sendHtml(ctx, GatewayConsoleHtml.HTML);
            return;
        }

        if (method == HttpMethod.GET && ("/health".equals(path) || "/healthz".equals(path) || "/readyz".equals(path))) {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("status", "UP");
            body.put("brokerId", config.brokerId());
            body.put("gatewayPort", gatewayPort);
            body.put("authEnabled", authService != null && authService.isEnabled());
            body.put("activeWebSockets", activeWebSockets.get());
            body.put("activeSseStreams", activeSseStreams.get());
            sendJson(ctx, HttpResponseStatus.OK, body);
            return;
        }

        // Enforce API key / Bearer token authentication for all non-public endpoints when enabled
        GatewayAuthService.Principal principal = authenticateHttp(ctx, req, qsd);
        if (authService != null && authService.isEnabled() && principal == null) {
            return;
        }

        if ("/v1/topics".equals(path)) {
            if (method == HttpMethod.GET) {
                if (!authorize(ctx, principal, Permission.CONSUME, "*")) return;
                handleListTopics(ctx);
                return;
            }
            if (method == HttpMethod.POST) {
                handleCreateTopic(ctx, req, principal);
                return;
            }
        }

        String[] segments = splitPath(path);
        // /v1/topics/{topic}
        if (segments.length == 3 && "v1".equals(segments[0]) && "topics".equals(segments[1])) {
            String topic = decodeSegment(segments[2]);
            if (!validateTopicOrRespond(ctx, topic)) return;
            if (method == HttpMethod.DELETE) {
                if (!authorize(ctx, principal, Permission.TOPIC_ADMIN, topic)) return;
                handleDeleteTopic(ctx, topic);
                return;
            }
            if (method == HttpMethod.GET) {
                if (!authorize(ctx, principal, Permission.CONSUME, topic)) return;
                handleGetTopic(ctx, topic);
                return;
            }
        }

        // /v1/topics/{topic}/records
        if (segments.length == 4 && "v1".equals(segments[0]) && "topics".equals(segments[1]) && "records".equals(segments[3])) {
            String topic = decodeSegment(segments[2]);
            if (!validateTopicOrRespond(ctx, topic)) return;
            if (method == HttpMethod.POST) {
                if (!authorize(ctx, principal, Permission.PRODUCE, topic)) return;
                handleProduceRecords(ctx, req, topic, null);
                return;
            }
        }

        // /v1/topics/{topic}/partitions/{partition}/records
        if (segments.length == 6 && "v1".equals(segments[0]) && "topics".equals(segments[1])
                && "partitions".equals(segments[3]) && "records".equals(segments[5])) {
            String topic = decodeSegment(segments[2]);
            if (!validateTopicOrRespond(ctx, topic)) return;
            int partition = parseNonNegativePartition(ctx, segments[4]);
            if (partition < 0) return;
            if (method == HttpMethod.POST) {
                if (!authorize(ctx, principal, Permission.PRODUCE, topic)) return;
                handleProduceRecords(ctx, req, topic, partition);
                return;
            }
            if (method == HttpMethod.GET) {
                if (!authorize(ctx, principal, Permission.CONSUME, topic)) return;
                handleFetchRecords(ctx, topic, partition, params);
                return;
            }
        }

        // /v1/topics/{topic}/partitions/{partition}/stream (SSE)
        if (segments.length == 6 && "v1".equals(segments[0]) && "topics".equals(segments[1])
                && "partitions".equals(segments[3]) && "stream".equals(segments[5])) {
            String topic = decodeSegment(segments[2]);
            if (!validateTopicOrRespond(ctx, topic)) return;
            int partition = parseNonNegativePartition(ctx, segments[4]);
            if (partition < 0) return;
            if (method == HttpMethod.GET) {
                if (!authorize(ctx, principal, Permission.CONSUME, topic)) return;
                handleSseStream(ctx, topic, partition, params);
                return;
            }
        }

        // /v1/consumers/{groupId}/offsets
        if (segments.length == 4 && "v1".equals(segments[0]) && "consumers".equals(segments[1]) && "offsets".equals(segments[3])) {
            String groupId = decodeSegment(segments[2]);
            if (method == HttpMethod.POST) {
                handleCommitOffsets(ctx, req, groupId, principal);
                return;
            }
            if (method == HttpMethod.GET) {
                String topic = firstParam(params, "topic");
                if (topic != null && !authorize(ctx, principal, Permission.CONSUME, topic)) return;
                handleFetchOffsets(ctx, groupId, params);
                return;
            }
        }

        // /v1/schemas/...
        if (segments.length >= 3 && "v1".equals(segments[0]) && "schemas".equals(segments[1])) {
            Permission needed = (method == HttpMethod.GET || "validate".equals(segments[segments.length - 1])
                    || "compatibility".equals(segments[2])) ? Permission.SCHEMA_READ : Permission.SCHEMA_WRITE;
            if (!authorize(ctx, principal, needed, "*")) return;
            if (handleSchemaRoutes(ctx, req, method, segments)) {
                return;
            }
        }

        // /v1/agent/... (Human-in-the-loop Lag Advisor Agent)
        if (segments.length >= 3 && "v1".equals(segments[0]) && "agent".equals(segments[1])) {
            if (!authorize(ctx, principal, Permission.AGENT_ADMIN, "*")) return;
            if (handleAgentRoutes(ctx, req, method, segments, principal)) {
                return;
            }
        }

        sendJsonError(ctx, HttpResponseStatus.NOT_FOUND, "Route not found: " + method + " " + path);
    }

    private void handleListTopics(ChannelHandlerContext ctx) {
        Map<String, List<Map<String, Object>>> topicMap = collectTopicsMetadata();
        List<Map<String, Object>> topics = new ArrayList<>();
        for (Map.Entry<String, List<Map<String, Object>>> e : topicMap.entrySet()) {
            Map<String, Object> t = new LinkedHashMap<>();
            t.put("name", e.getKey());
            t.put("partitions", e.getValue());
            topics.add(t);
        }
        sendJson(ctx, HttpResponseStatus.OK, Map.of("topics", topics));
    }

    private void handleGetTopic(ChannelHandlerContext ctx, String topic) {
        Map<String, List<Map<String, Object>>> topicMap = collectTopicsMetadata();
        List<Map<String, Object>> parts = topicMap.get(topic);
        if (parts == null) {
            sendJsonError(ctx, HttpResponseStatus.NOT_FOUND, "Topic not found: " + topic);
            return;
        }
        sendJson(ctx, HttpResponseStatus.OK, Map.of("name", topic, "partitions", parts));
    }

    private Map<String, List<Map<String, Object>>> collectTopicsMetadata() {
        Map<String, Map<Integer, Map<String, Object>>> byTopic = new TreeMap<>();

        if (metadataController != null) {
            MetadataImage image = metadataController.stateMachine().currentImage();
            for (MetadataImage.TopicImage ti : image.topics().values()) {
                Map<Integer, Map<String, Object>> parts = byTopic.computeIfAbsent(ti.name(), k -> new TreeMap<>());
                for (MetadataImage.PartitionImage pi : ti.partitions().values()) {
                    parts.put(pi.topicPartition().partition(), buildPartitionSummary(
                            pi.topicPartition(), pi.leaderId(), pi.replicas(), pi.isr()));
                }
            }
        }

        Set<TopicPartition> localTps = new HashSet<>(replicaManager.allPartitions().keySet());
        localTps.addAll(replicaManager.logManager().allLogs().keySet());
        for (TopicPartition tp : localTps) {
            Map<Integer, Map<String, Object>> parts = byTopic.computeIfAbsent(tp.topic(), k -> new TreeMap<>());
            parts.computeIfAbsent(tp.partition(), p -> {
                ReplicaManager.PartitionState st = replicaManager.allPartitions().get(tp);
                int leader = st != null ? st.leaderId() : config.brokerId();
                List<Integer> replicas = st != null ? st.replicas() : List.of(config.brokerId());
                List<Integer> isr = st != null ? List.copyOf(st.isr()) : List.of(config.brokerId());
                return buildPartitionSummary(tp, leader, replicas, isr);
            });
        }

        Map<String, List<Map<String, Object>>> result = new LinkedHashMap<>();
        for (Map.Entry<String, Map<Integer, Map<String, Object>>> e : byTopic.entrySet()) {
            result.put(e.getKey(), new ArrayList<>(e.getValue().values()));
        }
        return result;
    }

    private Map<String, Object> buildPartitionSummary(TopicPartition tp, int leaderId, List<Integer> replicas, List<Integer> isr) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("partition", tp.partition());
        m.put("leaderId", leaderId);
        m.put("replicas", replicas);
        m.put("isr", isr);
        PartitionLog pLog = replicaManager.logManager().getLog(tp);
        if (pLog != null) {
            m.put("logStartOffset", pLog.logStartOffset());
            m.put("logEndOffset", pLog.logEndOffset());
            m.put("highWatermark", pLog.highWatermark());
            m.put("lastStableOffset", pLog.lastStableOffset());
        } else {
            m.put("logStartOffset", 0L);
            m.put("logEndOffset", 0L);
            m.put("highWatermark", 0L);
            m.put("lastStableOffset", 0L);
        }
        return m;
    }

    private void handleCreateTopic(ChannelHandlerContext ctx, FullHttpRequest req, GatewayAuthService.Principal principal) {
        Map<String, Object> body = parseJsonBody(req);
        String name = JsonUtils.asString(body, "name");
        if (name == null || !VALID_TOPIC_PATTERN.matcher(name).matches()) {
            sendJsonError(ctx, HttpResponseStatus.BAD_REQUEST,
                    "Invalid or missing topic 'name' (must match [a-zA-Z0-9._-]{1,249})");
            return;
        }
        if (!authorize(ctx, principal, Permission.TOPIC_ADMIN, name)) return;
        int partitions = body.containsKey("partitions") ? JsonUtils.asInt(body, "partitions") : config.defaultPartitions();
        short rf = body.containsKey("replicationFactor")
                ? JsonUtils.asInt(body, "replicationFactor").shortValue()
                : (short) config.defaultReplicationFactor();

        if (metadataController != null && metadataController.isActiveController()) {
            ErrorCode code = metadataController.createTopic(name, partitions, rf).join();
            if (code == ErrorCode.TOPIC_ALREADY_EXISTS) {
                sendJsonError(ctx, HttpResponseStatus.CONFLICT, "Topic already exists: " + name);
                return;
            }
            if (code != ErrorCode.NONE) {
                sendJsonError(ctx, HttpResponseStatus.BAD_REQUEST, "Failed to create topic: " + code);
                return;
            }
        } else {
            for (int p = 0; p < partitions; p++) {
                replicaManager.getOrCreatePartition(new TopicPartition(name, p));
            }
        }

        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("name", name);
        resp.put("partitions", partitions);
        resp.put("replicationFactor", rf);
        resp.put("errorCode", ErrorCode.NONE.name());
        sendJson(ctx, HttpResponseStatus.CREATED, resp);
    }

    private void handleDeleteTopic(ChannelHandlerContext ctx, String topic) {
        if (metadataController == null || !metadataController.isActiveController()) {
            sendJsonError(ctx, HttpResponseStatus.SERVICE_UNAVAILABLE, "Broker is not active metadata controller");
            return;
        }
        ErrorCode code = metadataController.deleteTopic(topic).join();
        if (code == ErrorCode.UNKNOWN_TOPIC_OR_PARTITION) {
            sendJsonError(ctx, HttpResponseStatus.NOT_FOUND, "Topic not found: " + topic);
            return;
        }
        if (code != ErrorCode.NONE) {
            sendJsonError(ctx, HttpResponseStatus.INTERNAL_SERVER_ERROR, "Failed to delete topic: " + code);
            return;
        }
        sendJson(ctx, HttpResponseStatus.OK, Map.of("name", topic, "deleted", true, "errorCode", ErrorCode.NONE.name()));
    }

    private void handleProduceRecords(ChannelHandlerContext ctx, FullHttpRequest req, String topic, Integer pathPartition) {
        Map<String, Object> body = parseJsonBody(req);
        short acks = body.containsKey("acks") ? JsonUtils.asInt(body, "acks").shortValue() : (short) 1;

        List<Map<String, Object>> recordItems = JsonUtils.asObjectList(body, "records");
        if (recordItems == null) {
            recordItems = List.of(body);
        }
        if (recordItems.isEmpty()) {
            sendJsonError(ctx, HttpResponseStatus.BAD_REQUEST, "No records supplied");
            return;
        }

        Map<TopicPartition, List<Record>> grouped = new LinkedHashMap<>();
        for (Map<String, Object> item : recordItems) {
            int p = pathPartition != null ? pathPartition
                    : (item.containsKey("partition") && item.get("partition") != null ? JsonUtils.asInt(item, "partition") : 0);
            TopicPartition tp = new TopicPartition(topic, p);
            Record record = toRecord(item);
            grouped.computeIfAbsent(tp, k -> new ArrayList<>()).add(record);
        }

        Map<TopicPartition, RecordBatch> batches = new LinkedHashMap<>();
        for (Map.Entry<TopicPartition, List<Record>> e : grouped.entrySet()) {
            RecordBatch.Builder builder = RecordBatch.builder(0L);
            for (Record r : e.getValue()) {
                builder.append(r);
            }
            RecordBatch batch = builder.build();
            batches.put(e.getKey(), batch);
            if (metrics != null) {
                metrics.recordProduceRequest();
                metrics.recordMessageIn(topic, batch.recordsCount(), batch.sizeInBytes());
            }
        }

        Map<TopicPartition, ProduceResponse.PartitionProduceResult> results =
                replicaManager.appendRecordsAsync(acks, batches).join();

        List<Map<String, Object>> offsets = new ArrayList<>();
        boolean schemaError = false;
        ErrorCode firstError = ErrorCode.NONE;
        for (Map.Entry<TopicPartition, ProduceResponse.PartitionProduceResult> e : results.entrySet()) {
            ProduceResponse.PartitionProduceResult pr = e.getValue();
            if (pr.errorCode() == ErrorCode.SCHEMA_VALIDATION_FAILED || pr.errorCode() == ErrorCode.SCHEMA_NOT_FOUND) {
                schemaError = true;
                firstError = pr.errorCode();
            }
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("topic", e.getKey().topic());
            row.put("partition", e.getKey().partition());
            row.put("baseOffset", pr.baseOffset());
            row.put("timestamp", pr.logAppendTime());
            row.put("errorCode", pr.errorCode().name());
            offsets.add(row);
        }

        HttpResponseStatus status = schemaError ? HttpResponseStatus.UNPROCESSABLE_ENTITY : HttpResponseStatus.OK;
        Map<String, Object> resp = new LinkedHashMap<>();
        if (schemaError) {
            resp.put("errorCode", firstError.name());
            resp.put("message", firstError.description());
        }
        resp.put("offsets", offsets);
        sendJson(ctx, status, resp);
    }

    private void handleFetchRecords(ChannelHandlerContext ctx, String topic, int partition, Map<String, List<String>> params) {
        long offset = parseLongParam(params, "offset", 0L);
        int maxBytes = parseIntParam(params, "maxBytes", 1024 * 1024);
        int limit = parseIntParam(params, "limit", 1000);
        IsolationLevel iso = parseIsolationLevel(firstParam(params, "isolation"));

        TopicPartition tp = new TopicPartition(topic, partition);
        FetchResultPage page = readRecordsPage(tp, offset, maxBytes, limit, iso);
        if (page.errorCode() == ErrorCode.UNKNOWN_TOPIC_OR_PARTITION) {
            sendJsonError(ctx, HttpResponseStatus.NOT_FOUND, "Unknown topic or partition: " + tp);
            return;
        }
        if (page.errorCode() == ErrorCode.OFFSET_OUT_OF_BOUNDS) {
            sendJsonError(ctx, HttpResponseStatus.BAD_REQUEST, "Offset out of bounds: " + offset);
            return;
        }
        if (page.errorCode() != ErrorCode.NONE) {
            sendJsonError(ctx, HttpResponseStatus.INTERNAL_SERVER_ERROR, "Fetch failed: " + page.errorCode());
            return;
        }

        if (metrics != null) {
            metrics.recordFetchRequest();
        }

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("topic", topic);
        body.put("partition", partition);
        body.put("isolationLevel", iso.name());
        body.put("highWatermark", page.highWatermark());
        body.put("nextOffset", page.nextOffset());
        body.put("records", page.records());
        sendJson(ctx, HttpResponseStatus.OK, body);
    }

    private void handleSseStream(ChannelHandlerContext ctx, String topic, int partition, Map<String, List<String>> params) {
        long startOffset = parseLongParam(params, "offset", 0L);
        IsolationLevel iso = parseIsolationLevel(firstParam(params, "isolation"));
        TopicPartition tp = new TopicPartition(topic, partition);

        HttpResponse resp = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
        resp.headers().set(HttpHeaderNames.CONTENT_TYPE, "text/event-stream; charset=utf-8");
        resp.headers().set(HttpHeaderNames.CACHE_CONTROL, "no-cache");
        resp.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.KEEP_ALIVE);
        resp.headers().set(HttpHeaderNames.TRANSFER_ENCODING, HttpHeaderValues.CHUNKED);
        addCorsHeaders(resp.headers());
        ctx.writeAndFlush(resp);

        AtomicBoolean streamActive = new AtomicBoolean(true);
        activeSseFlag = streamActive;
        activeSseStreams.incrementAndGet();

        long nextOffset = startOffset;
        long lastKeepaliveMs = System.currentTimeMillis();
        try {
            while (serverRunning.get() && streamActive.get() && ctx.channel().isActive()) {
                FetchResultPage page = readRecordsPage(tp, nextOffset, 262144, 200, iso);
                if (page.errorCode() == ErrorCode.NONE && !page.records().isEmpty()) {
                    for (Map<String, Object> rec : page.records()) {
                        if (!ctx.channel().isActive() || !streamActive.get()) break;
                        String event = "event: record\nid: " + rec.get("offset")
                                + "\ndata: " + JsonUtils.toJson(rec) + "\n\n";
                        ctx.writeAndFlush(new DefaultHttpContent(Unpooled.copiedBuffer(event, StandardCharsets.UTF_8)));
                    }
                    nextOffset = page.nextOffset();
                    lastKeepaliveMs = System.currentTimeMillis();
                } else {
                    long now = System.currentTimeMillis();
                    if (now - lastKeepaliveMs >= 15000) {
                        ctx.writeAndFlush(new DefaultHttpContent(Unpooled.copiedBuffer(": keepalive\n\n", StandardCharsets.UTF_8)));
                        lastKeepaliveMs = now;
                    }
                    Thread.sleep(25);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            streamActive.set(false);
            activeSseStreams.decrementAndGet();
            if (ctx.channel().isActive()) {
                ctx.writeAndFlush(LastHttpContent.EMPTY_LAST_CONTENT);
            }
        }
    }

    private void handleCommitOffsets(
            ChannelHandlerContext ctx,
            FullHttpRequest req,
            String groupId,
            GatewayAuthService.Principal principal
    ) {
        Map<String, Object> body = parseJsonBody(req);
        List<Map<String, Object>> offsetsList = JsonUtils.asObjectList(body, "offsets");
        if (offsetsList == null) {
            offsetsList = List.of(body);
        }

        Map<TopicPartition, OffsetCommitRequest.PartitionCommitData> map = new LinkedHashMap<>();
        for (Map<String, Object> item : offsetsList) {
            String topic = JsonUtils.asString(item, "topic");
            if (!authorize(ctx, principal, Permission.CONSUME, topic)) return;
            int partition = item.containsKey("partition") ? JsonUtils.asInt(item, "partition") : 0;
            long offset = JsonUtils.asLong(item, "offset");
            String metadata = JsonUtils.asString(item, "metadata");
            map.put(new TopicPartition(topic, partition),
                    new OffsetCommitRequest.PartitionCommitData(offset, metadata != null ? metadata : ""));
        }

        RequestHeader header = new RequestHeader(ApiKeys.OFFSET_COMMIT, (short) 1, 0, "http-gateway");
        OffsetCommitRequest ocReq = new OffsetCommitRequest(header, groupId, 0, "http-gateway", map);
        OffsetCommitResponse ocResp = groupCoordinator.handleOffsetCommit(ocReq);

        List<Map<String, Object>> results = new ArrayList<>();
        for (Map.Entry<TopicPartition, ErrorCode> e : ocResp.responses().entrySet()) {
            results.add(Map.of(
                    "topic", e.getKey().topic(),
                    "partition", e.getKey().partition(),
                    "errorCode", e.getValue().name()
            ));
        }
        sendJson(ctx, HttpResponseStatus.OK, Map.of("groupId", groupId, "results", results));
    }

    private void handleFetchOffsets(ChannelHandlerContext ctx, String groupId, Map<String, List<String>> params) {
        String topic = firstParam(params, "topic");
        if (topic == null || topic.isBlank()) {
            sendJsonError(ctx, HttpResponseStatus.BAD_REQUEST, "Missing required query param 'topic'");
            return;
        }
        int partition = parseIntParam(params, "partition", 0);
        TopicPartition tp = new TopicPartition(topic, partition);

        RequestHeader header = new RequestHeader(ApiKeys.OFFSET_FETCH, (short) 1, 0, "http-gateway");
        OffsetFetchRequest ofReq = new OffsetFetchRequest(header, groupId, List.of(tp));
        OffsetFetchResponse ofResp = groupCoordinator.handleOffsetFetch(ofReq);
        OffsetFetchResponse.PartitionOffsetFetchData data = ofResp.responses().get(tp);

        Map<String, Object> row = new LinkedHashMap<>();
        row.put("groupId", groupId);
        row.put("topic", topic);
        row.put("partition", partition);
        row.put("offset", data != null ? data.offset() : -1L);
        row.put("metadata", data != null ? data.metadata() : "");
        row.put("errorCode", data != null ? data.errorCode().name() : ErrorCode.NONE.name());
        sendJson(ctx, HttpResponseStatus.OK, row);
    }

    private void handleWebSocketText(ChannelHandlerContext ctx, String jsonText) {
        Map<String, Object> msg = JsonUtils.parseObject(jsonText);
        String action = JsonUtils.asString(msg, "action");
        if (action == null) {
            sendWsJson(ctx, Map.of("type", "error", "message", "Missing 'action' field"));
            return;
        }

        switch (action.toLowerCase(Locale.ROOT)) {
            case "ping" -> sendWsJson(ctx, Map.of("type", "pong", "timestamp", System.currentTimeMillis()));
            case "produce" -> handleWsProduce(ctx, msg);
            case "subscribe" -> handleWsSubscribe(ctx, msg);
            case "unsubscribe" -> handleWsUnsubscribe(ctx, msg);
            default -> sendWsJson(ctx, Map.of("type", "error", "message", "Unknown action: " + action));
        }
    }

    private void handleWsProduce(ChannelHandlerContext ctx, Map<String, Object> msg) {
        String requestId = JsonUtils.asString(msg, "requestId");
        String topic = JsonUtils.asString(msg, "topic");
        if (topic == null || !VALID_TOPIC_PATTERN.matcher(topic).matches()) {
            sendWsJson(ctx, Map.of("type", "error", "message", "Invalid or missing 'topic' field"));
            return;
        }
        if (!authorizeWs(ctx, Permission.PRODUCE, topic, requestId)) return;
        int partition = msg.containsKey("partition") && msg.get("partition") != null ? JsonUtils.asInt(msg, "partition") : 0;
        short acks = msg.containsKey("acks") && msg.get("acks") != null ? JsonUtils.asInt(msg, "acks").shortValue() : (short) 1;
        TopicPartition tp = new TopicPartition(topic, partition);

        Record record = toRecord(msg);
        RecordBatch batch = RecordBatch.builder(0L).append(record).build();
        if (metrics != null) {
            metrics.recordProduceRequest();
            metrics.recordMessageIn(topic, batch.recordsCount(), batch.sizeInBytes());
        }

        Map<TopicPartition, ProduceResponse.PartitionProduceResult> results =
                replicaManager.appendRecordsAsync(acks, Map.of(tp, batch)).join();
        ProduceResponse.PartitionProduceResult pr = results.get(tp);

        Map<String, Object> ack = new LinkedHashMap<>();
        ack.put("type", "produceAck");
        if (requestId != null) ack.put("requestId", requestId);
        ack.put("topic", topic);
        ack.put("partition", partition);
        ack.put("baseOffset", pr != null ? pr.baseOffset() : -1L);
        ack.put("timestamp", pr != null ? pr.logAppendTime() : -1L);
        ack.put("errorCode", pr != null ? pr.errorCode().name() : ErrorCode.UNKNOWN_SERVER_ERROR.name());
        sendWsJson(ctx, ack);
    }

    private void handleWsSubscribe(ChannelHandlerContext ctx, Map<String, Object> msg) {
        String topic = JsonUtils.asString(msg, "topic");
        if (topic == null || !VALID_TOPIC_PATTERN.matcher(topic).matches()) {
            sendWsJson(ctx, Map.of("type", "error", "message", "Invalid or missing 'topic' field"));
            return;
        }
        if (!authorizeWs(ctx, Permission.CONSUME, topic, null)) return;
        int partition = msg.containsKey("partition") && msg.get("partition") != null ? JsonUtils.asInt(msg, "partition") : 0;
        long startOffset = msg.containsKey("offset") && msg.get("offset") != null ? JsonUtils.asLong(msg, "offset") : 0L;
        IsolationLevel iso = parseIsolationLevel(JsonUtils.asString(msg, "isolation"));

        TopicPartition tp = new TopicPartition(topic, partition);
        AtomicBoolean prev = wsSubscriptions.remove(tp);
        if (prev != null) prev.set(false);

        AtomicBoolean active = new AtomicBoolean(true);
        wsSubscriptions.put(tp, active);

        sendWsJson(ctx, Map.of(
                "type", "subscribed",
                "topic", topic,
                "partition", partition,
                "offset", startOffset,
                "isolationLevel", iso.name()
        ));

        executor.submit(() -> {
            long nextOffset = startOffset;
            try {
                while (serverRunning.get() && active.get() && ctx.channel().isActive()) {
                    FetchResultPage page = readRecordsPage(tp, nextOffset, 262144, 200, iso);
                    if (page.errorCode() == ErrorCode.NONE && !page.records().isEmpty()) {
                        for (Map<String, Object> rec : page.records()) {
                            if (!active.get() || !ctx.channel().isActive()) break;
                            Map<String, Object> event = new LinkedHashMap<>(rec);
                            event.put("type", "record");
                            event.put("topic", topic);
                            event.put("partition", partition);
                            sendWsJson(ctx, event);
                        }
                        nextOffset = page.nextOffset();
                    } else {
                        Thread.sleep(20);
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                active.set(false);
            }
        });
    }

    private void handleWsUnsubscribe(ChannelHandlerContext ctx, Map<String, Object> msg) {
        String topic = JsonUtils.asString(msg, "topic");
        int partition = msg.containsKey("partition") && msg.get("partition") != null ? JsonUtils.asInt(msg, "partition") : 0;
        TopicPartition tp = new TopicPartition(topic, partition);
        AtomicBoolean prev = wsSubscriptions.remove(tp);
        if (prev != null) prev.set(false);
        sendWsJson(ctx, Map.of("type", "unsubscribed", "topic", topic != null ? topic : "", "partition", partition));
    }

    private record FetchResultPage(ErrorCode errorCode, long highWatermark, long nextOffset, List<Map<String, Object>> records) {}

    private FetchResultPage readRecordsPage(TopicPartition tp, long startOffset, int maxBytes, int limit, IsolationLevel iso) {
        Map<TopicPartition, FetchResponse.PartitionFetchResult> resMap = replicaManager.readRecords(
                null, 0, 1, maxBytes, iso.id(),
                Map.of(tp, new FetchRequest.PartitionFetchData(startOffset, maxBytes))
        );
        FetchResponse.PartitionFetchResult res = resMap.get(tp);
        if (res == null) {
            return new FetchResultPage(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, 0L, startOffset, Collections.emptyList());
        }
        if (res.errorCode() != ErrorCode.NONE) {
            return new FetchResultPage(res.errorCode(), res.highWatermark(), startOffset, Collections.emptyList());
        }

        List<Map<String, Object>> list = new ArrayList<>();
        long nextOffset = startOffset;

        byte[] data = res.recordsData();
        if (data != null && data.length > 0) {
            ByteBuffer buf = ByteBuffer.wrap(data);
            while (buf.hasRemaining() && list.size() < limit) {
                RecordBatch batch = RecordBatch.readFrom(buf);
                if (batch == null) break;
                if (batch.isControlBatch()) continue;

                for (Record r : batch.records()) {
                    if (r.offset() < startOffset) continue;
                    if (list.size() >= limit) break;

                    Map<String, Object> row = new LinkedHashMap<>();
                    row.put("offset", r.offset());
                    row.put("timestamp", r.timestamp());
                    if (r.key() != null) {
                        row.put("key", new String(r.key(), StandardCharsets.UTF_8));
                        row.put("keyBase64", Base64.getEncoder().encodeToString(r.key()));
                    } else {
                        row.put("key", null);
                    }
                    if (r.value() != null) {
                        row.put("value", new String(r.value(), StandardCharsets.UTF_8));
                        row.put("valueBase64", Base64.getEncoder().encodeToString(r.value()));
                    } else {
                        row.put("value", null);
                    }
                    if (r.headers() != null && !r.headers().isEmpty()) {
                        Map<String, String> hdrMap = new LinkedHashMap<>();
                        for (Header h : r.headers()) {
                            hdrMap.put(h.key(), h.value() != null ? new String(h.value(), StandardCharsets.UTF_8) : null);
                        }
                        row.put("headers", hdrMap);
                    }
                    list.add(row);
                    nextOffset = r.offset() + 1;
                }
            }
        }
        return new FetchResultPage(ErrorCode.NONE, res.highWatermark(), nextOffset, list);
    }

    private boolean handleSchemaRoutes(ChannelHandlerContext ctx, FullHttpRequest req, HttpMethod method, String[] segments) {
        if (schemaRegistry == null) {
            sendJsonError(ctx, HttpResponseStatus.SERVICE_UNAVAILABLE, "Schema registry is not enabled");
            return true;
        }

        // GET /v1/schemas/subjects
        if (segments.length == 3 && "subjects".equals(segments[2]) && method == HttpMethod.GET) {
            sendJson(ctx, HttpResponseStatus.OK, Map.of("subjects", schemaRegistry.listSubjects()));
            return true;
        }

        // GET /v1/schemas/ids/{id}
        if (segments.length == 4 && "ids".equals(segments[2]) && method == HttpMethod.GET) {
            int id = Integer.parseInt(segments[3]);
            SchemaVersion sv = schemaRegistry.getById(id);
            if (sv == null) {
                sendJsonError(ctx, HttpResponseStatus.NOT_FOUND, "Schema ID not found: " + id);
                return true;
            }
            sendJson(ctx, HttpResponseStatus.OK, schemaVersionToMap(sv));
            return true;
        }

        // GET / PUT /v1/schemas/config
        if (segments.length == 3 && "config".equals(segments[2])) {
            if (method == HttpMethod.GET) {
                sendJson(ctx, HttpResponseStatus.OK, Map.of("compatibilityLevel", schemaRegistry.getDefaultCompatibility().name()));
                return true;
            }
            if (method == HttpMethod.PUT) {
                Map<String, Object> body = parseJsonBody(req);
                CompatibilityMode mode = CompatibilityMode.valueOf(JsonUtils.asString(body, "compatibility").toUpperCase(Locale.ROOT));
                schemaRegistry.setDefaultCompatibility(mode);
                sendJson(ctx, HttpResponseStatus.OK, Map.of("compatibility", mode.name()));
                return true;
            }
        }

        // GET / PUT /v1/schemas/config/{subject}
        if (segments.length == 4 && "config".equals(segments[2])) {
            String subject = decodeSegment(segments[3]);
            if (method == HttpMethod.GET) {
                sendJson(ctx, HttpResponseStatus.OK, Map.of("subject", subject, "compatibilityLevel", schemaRegistry.getCompatibility(subject).name()));
                return true;
            }
            if (method == HttpMethod.PUT) {
                Map<String, Object> body = parseJsonBody(req);
                CompatibilityMode mode = CompatibilityMode.valueOf(JsonUtils.asString(body, "compatibility").toUpperCase(Locale.ROOT));
                schemaRegistry.setCompatibility(subject, mode);
                sendJson(ctx, HttpResponseStatus.OK, Map.of("subject", subject, "compatibility", mode.name()));
                return true;
            }
        }

        // GET / POST /v1/schemas/subjects/{subject}/versions
        if (segments.length == 5 && "subjects".equals(segments[2]) && "versions".equals(segments[4])) {
            String subject = decodeSegment(segments[3]);
            if (method == HttpMethod.GET) {
                sendJson(ctx, HttpResponseStatus.OK, Map.of("subject", subject, "versions", schemaRegistry.listVersions(subject)));
                return true;
            }
            if (method == HttpMethod.POST) {
                Map<String, Object> body = parseJsonBody(req);
                String rawSchema = extractSchemaText(body);
                String typeStr = JsonUtils.asString(body, "schemaType");
                SchemaType type = typeStr != null ? SchemaType.valueOf(typeStr.toUpperCase(Locale.ROOT)) : SchemaType.JSON;
                SchemaRegistry.RegisterResult res = schemaRegistry.register(subject, type, rawSchema);
                if (res.errorCode() == ErrorCode.INCOMPATIBLE_SCHEMA) {
                    sendJsonError(ctx, HttpResponseStatus.CONFLICT, res.errorMessage());
                    return true;
                }
                if (res.errorCode() != ErrorCode.NONE) {
                    sendJsonError(ctx, HttpResponseStatus.BAD_REQUEST, res.errorMessage());
                    return true;
                }
                sendJson(ctx, HttpResponseStatus.CREATED, Map.of("id", res.id(), "version", res.version(), "subject", subject));
                return true;
            }
        }

        // GET /v1/schemas/subjects/{subject}/versions/{version}
        if (segments.length == 6 && "subjects".equals(segments[2]) && "versions".equals(segments[4]) && method == HttpMethod.GET) {
            String subject = decodeSegment(segments[3]);
            String verStr = segments[5];
            SchemaVersion sv = "latest".equalsIgnoreCase(verStr)
                    ? schemaRegistry.getLatest(subject)
                    : schemaRegistry.getBySubjectAndVersion(subject, Integer.parseInt(verStr));
            if (sv == null) {
                sendJsonError(ctx, HttpResponseStatus.NOT_FOUND, "Schema version not found for " + subject + ":" + verStr);
                return true;
            }
            sendJson(ctx, HttpResponseStatus.OK, schemaVersionToMap(sv));
            return true;
        }

        // POST /v1/schemas/subjects/{subject}/validate
        if (segments.length == 5 && "subjects".equals(segments[2]) && "validate".equals(segments[4]) && method == HttpMethod.POST) {
            String subject = decodeSegment(segments[3]);
            Map<String, Object> body = parseJsonBody(req);
            byte[] payload = decodeBytesField(body, "payload", "payloadBase64");
            JsonSchemaValidator.ValidationResult valRes = schemaRegistry.validatePayload(subject, payload);
            Map<String, Object> resp = new LinkedHashMap<>();
            resp.put("valid", valRes.valid());
            if (valRes.errorMessage() != null) resp.put("error", valRes.errorMessage());
            sendJson(ctx, valRes.valid() ? HttpResponseStatus.OK : HttpResponseStatus.UNPROCESSABLE_ENTITY, resp);
            return true;
        }

        // POST /v1/schemas/compatibility/subjects/{subject}/versions/{version}
        if (segments.length == 7 && "compatibility".equals(segments[2]) && "subjects".equals(segments[3])
                && "versions".equals(segments[5]) && method == HttpMethod.POST) {
            String subject = decodeSegment(segments[4]);
            String version = segments[6];
            Map<String, Object> body = parseJsonBody(req);
            String candidateSchema = extractSchemaText(body);
            JsonSchemaValidator.CompatibilityResult compat =
                    schemaRegistry.testCompatibility(subject, version, SchemaType.JSON, candidateSchema);
            Map<String, Object> resp = new LinkedHashMap<>();
            resp.put("isCompatible", compat.compatible());
            if (compat.reason() != null) resp.put("reason", compat.reason());
            sendJson(ctx, HttpResponseStatus.OK, resp);
            return true;
        }

        return false;
    }

    private boolean handleAgentRoutes(
            ChannelHandlerContext ctx,
            FullHttpRequest req,
            HttpMethod method,
            String[] segments,
            GatewayAuthService.Principal principal
    ) {
        if (lagAdvisorAgent == null) {
            sendJsonError(ctx, HttpResponseStatus.SERVICE_UNAVAILABLE, "Lag advisor agent is not enabled");
            return true;
        }

        // GET /v1/agent/proposals
        if (segments.length == 3 && "proposals".equals(segments[2]) && method == HttpMethod.GET) {
            lagAdvisorAgent.evaluateLag();
            List<Map<String, Object>> list = new ArrayList<>();
            for (LagAdvisorAgent.AgentProposal p : lagAdvisorAgent.listProposals()) {
                list.add(p.toMap());
            }
            sendJson(ctx, HttpResponseStatus.OK, Map.of(
                    "agent", "LagAdvisorAgent",
                    "lagThreshold", lagAdvisorAgent.lagThreshold(),
                    "lastScanMs", lagAdvisorAgent.lastScanMs(),
                    "proposals", list
            ));
            return true;
        }

        // POST /v1/agent/scan
        if (segments.length == 3 && "scan".equals(segments[2]) && method == HttpMethod.POST) {
            List<LagAdvisorAgent.AgentProposal> created = lagAdvisorAgent.evaluateLag();
            List<Map<String, Object>> list = new ArrayList<>();
            for (LagAdvisorAgent.AgentProposal p : created) {
                list.add(p.toMap());
            }
            sendJson(ctx, HttpResponseStatus.OK, Map.of("createdCount", created.size(), "created", list));
            return true;
        }

        // POST /v1/agent/proposals/{id}/approve or /reject
        if (segments.length == 5 && "proposals".equals(segments[2]) && method == HttpMethod.POST) {
            String proposalId = decodeSegment(segments[3]);
            String decision = segments[4];
            Map<String, Object> body = parseJsonBody(req);
            String operator = principal != null ? principal.name() : JsonUtils.asString(body, "operator");
            String note = JsonUtils.asString(body, "note");

            Optional<LagAdvisorAgent.AgentProposal> result;
            if ("approve".equals(decision)) {
                result = lagAdvisorAgent.approveProposal(proposalId, operator, note);
            } else if ("reject".equals(decision)) {
                result = lagAdvisorAgent.rejectProposal(proposalId, operator, note);
            } else {
                return false;
            }

            if (result.isEmpty()) {
                sendJsonError(ctx, HttpResponseStatus.NOT_FOUND, "Proposal not found: " + proposalId);
                return true;
            }
            sendJson(ctx, HttpResponseStatus.OK, result.get().toMap());
            return true;
        }

        return false;
    }

    private GatewayAuthService.Principal authenticateHttp(
            ChannelHandlerContext ctx,
            FullHttpRequest req,
            QueryStringDecoder qsd
    ) {
        if (authService == null || !authService.isEnabled()) {
            return null;
        }
        Optional<GatewayAuthService.Principal> principal = authService.authenticateRequest(req, qsd);
        if (principal.isEmpty()) {
            sendJsonError(ctx, HttpResponseStatus.UNAUTHORIZED, "Valid Bearer token or X-API-Key header required");
            return null;
        }
        return principal.get();
    }

    private boolean authorize(
            ChannelHandlerContext ctx,
            GatewayAuthService.Principal principal,
            Permission permission,
            String topic
    ) {
        if (authService == null || !authService.isEnabled()) {
            return true;
        }
        if (principal == null || !principal.hasPermission(permission, topic)) {
            sendJsonError(ctx, HttpResponseStatus.FORBIDDEN,
                    "Insufficient permission " + permission.name() + " for topic '" + topic + "'");
            return false;
        }
        return true;
    }

    private boolean authorizeWs(ChannelHandlerContext ctx, Permission permission, String topic, String requestId) {
        if (authService == null || !authService.isEnabled()) {
            return true;
        }
        GatewayAuthService.Principal principal = ctx.channel().attr(GatewayAuthService.CHANNEL_PRINCIPAL_KEY).get();
        if (principal == null || !principal.hasPermission(permission, topic)) {
            Map<String, Object> err = new LinkedHashMap<>();
            err.put("type", "error");
            err.put("status", 403);
            err.put("errorCode", "FORBIDDEN");
            if (requestId != null) err.put("requestId", requestId);
            err.put("message", "Insufficient " + permission.name() + " permission for topic '" + topic + "'");
            sendWsJson(ctx, err);
            return false;
        }
        return true;
    }

    private boolean validateTopicOrRespond(ChannelHandlerContext ctx, String topic) {
        if (topic == null || !VALID_TOPIC_PATTERN.matcher(topic).matches()) {
            sendJsonError(ctx, HttpResponseStatus.BAD_REQUEST, "Invalid topic name: " + topic);
            return false;
        }
        return true;
    }

    private int parseNonNegativePartition(ChannelHandlerContext ctx, String raw) {
        try {
            int p = Integer.parseInt(raw);
            if (p < 0) {
                sendJsonError(ctx, HttpResponseStatus.BAD_REQUEST, "Partition index must be >= 0");
                return -1;
            }
            return p;
        } catch (NumberFormatException e) {
            sendJsonError(ctx, HttpResponseStatus.BAD_REQUEST, "Invalid partition number: " + raw);
            return -1;
        }
    }

    private static Map<String, Object> schemaVersionToMap(SchemaVersion sv) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", sv.id());
        m.put("subject", sv.subject());
        m.put("version", sv.version());
        m.put("schemaType", sv.schemaType().name());
        m.put("schema", sv.rawSchema());
        m.put("createdAtMs", sv.createdAtMs());
        return m;
    }

    private static String extractSchemaText(Map<String, Object> body) {
        Object raw = body.get("schema");
        if (raw == null) return null;
        if (raw instanceof Map<?, ?> || raw instanceof List<?>) {
            return JsonUtils.toJson(raw);
        }
        return String.valueOf(raw);
    }

    private static Record toRecord(Map<String, Object> item) {
        byte[] keyBytes = decodeBytesField(item, "key", "keyBase64");
        byte[] valBytes = decodeBytesField(item, "value", "valueBase64");
        List<Header> headers = new ArrayList<>();
        if (item.get("headers") instanceof Map<?, ?> hdrMap) {
            for (Map.Entry<?, ?> e : hdrMap.entrySet()) {
                String k = String.valueOf(e.getKey());
                String v = e.getValue() != null ? String.valueOf(e.getValue()) : null;
                headers.add(new Header(k, v));
            }
        }
        if (item.containsKey("schemaId") && item.get("schemaId") != null) {
            headers.add(new Header(SchemaConstants.SCHEMA_ID_HEADER, String.valueOf(item.get("schemaId"))));
        }
        return headers.isEmpty()
                ? new Record(keyBytes, valBytes)
                : new Record(-1L, System.currentTimeMillis(), keyBytes, valBytes, headers);
    }

    private static byte[] decodeBytesField(Map<String, Object> item, String textField, String base64Field) {
        String b64 = JsonUtils.asString(item, base64Field);
        if (b64 != null) {
            return Base64.getDecoder().decode(b64);
        }
        Object raw = item.get(textField);
        if (raw == null) return null;
        if (raw instanceof Map<?, ?> || raw instanceof List<?>) {
            return JsonUtils.toJson(raw).getBytes(StandardCharsets.UTF_8);
        }
        return String.valueOf(raw).getBytes(StandardCharsets.UTF_8);
    }

    private static Map<String, Object> parseJsonBody(FullHttpRequest req) {
        ByteBuf content = req.content();
        if (content == null || !content.isReadable()) {
            return Collections.emptyMap();
        }
        String text = content.toString(StandardCharsets.UTF_8);
        if (text.isBlank()) {
            return Collections.emptyMap();
        }
        return JsonUtils.parseObject(text);
    }

    private static String[] splitPath(String path) {
        if (path == null || path.isEmpty() || "/".equals(path)) return new String[0];
        String trimmed = path.startsWith("/") ? path.substring(1) : path;
        if (trimmed.endsWith("/")) trimmed = trimmed.substring(0, trimmed.length() - 1);
        return trimmed.isEmpty() ? new String[0] : trimmed.split("/");
    }

    private static String decodeSegment(String s) {
        return URLDecoder.decode(s, StandardCharsets.UTF_8);
    }

    private static String firstParam(Map<String, List<String>> params, String name) {
        List<String> values = params.get(name);
        return (values == null || values.isEmpty()) ? null : values.get(0);
    }

    private static int parseIntParam(Map<String, List<String>> params, String name, int defaultValue) {
        String v = firstParam(params, name);
        return (v == null || v.isBlank()) ? defaultValue : Integer.parseInt(v);
    }

    private static long parseLongParam(Map<String, List<String>> params, String name, long defaultValue) {
        String v = firstParam(params, name);
        return (v == null || v.isBlank()) ? defaultValue : Long.parseLong(v);
    }

    private static IsolationLevel parseIsolationLevel(String raw) {
        if (raw != null && ("READ_COMMITTED".equalsIgnoreCase(raw) || "1".equals(raw))) {
            return IsolationLevel.READ_COMMITTED;
        }
        return IsolationLevel.READ_UNCOMMITTED;
    }

    private static void sendWsJson(ChannelHandlerContext ctx, Object payload) {
        if (ctx.channel().isActive()) {
            ctx.writeAndFlush(new TextWebSocketFrame(JsonUtils.toJson(payload)));
        }
    }

    private static void sendJson(ChannelHandlerContext ctx, HttpResponseStatus status, Object payload) {
        byte[] bytes = JsonUtils.toJson(payload).getBytes(StandardCharsets.UTF_8);
        FullHttpResponse resp = new DefaultFullHttpResponse(
                HttpVersion.HTTP_1_1, status, Unpooled.wrappedBuffer(bytes));
        resp.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/json; charset=utf-8");
        resp.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, bytes.length);
        addCorsHeaders(resp.headers());
        ctx.writeAndFlush(resp);
    }

    private static void sendJsonError(ChannelHandlerContext ctx, HttpResponseStatus status, String message) {
        Map<String, Object> err = new LinkedHashMap<>();
        err.put("error", status.reasonPhrase());
        err.put("status", status.code());
        err.put("message", message != null ? message : status.reasonPhrase());
        sendJson(ctx, status, err);
    }

    private static void sendHtml(ChannelHandlerContext ctx, String html) {
        byte[] bytes = html.getBytes(StandardCharsets.UTF_8);
        FullHttpResponse resp = new DefaultFullHttpResponse(
                HttpVersion.HTTP_1_1, HttpResponseStatus.OK, Unpooled.wrappedBuffer(bytes));
        resp.headers().set(HttpHeaderNames.CONTENT_TYPE, "text/html; charset=utf-8");
        resp.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, bytes.length);
        addCorsHeaders(resp.headers());
        ctx.writeAndFlush(resp);
    }

    private static void addCorsHeaders(HttpHeaders headers) {
        headers.set(HttpHeaderNames.ACCESS_CONTROL_ALLOW_ORIGIN, "*");
        headers.set(HttpHeaderNames.ACCESS_CONTROL_ALLOW_METHODS, "GET, POST, PUT, DELETE, OPTIONS");
        headers.set(HttpHeaderNames.ACCESS_CONTROL_ALLOW_HEADERS, "Content-Type, Authorization, X-API-Key");
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.debug("Gateway channel exception on {}: {}", ctx.channel().remoteAddress(), cause.getMessage());
        ctx.close().addListener(ChannelFutureListener.CLOSE);
    }
}
