package io.pulsemq.client;

import io.pulsemq.common.ErrorCode;
import io.pulsemq.common.Record;
import io.pulsemq.common.RecordBatch;
import io.pulsemq.common.TopicPartition;
import io.pulsemq.protocol.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * High-throughput thread-safe producer client for publishing messages to PulseMQ topic partitions.
 * Supports configurable acks, memory buffer pooling, micro-batching, and full transactional EOS.
 */
public class PulseProducer implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(PulseProducer.class);

    private final NetworkClient networkClient;
    private final String clientId;
    private final short acks;
    private final RecordAccumulator accumulator;
    private final boolean batchingEnabled;
    private final Thread senderThread;
    private final AtomicBoolean running = new AtomicBoolean(true);

    // Transactional state
    private final String transactionalId;
    private volatile long producerId = -1L;
    private volatile short producerEpoch = 0;
    private volatile boolean inTransaction = false;
    private final Set<TopicPartition> partitionsInTransaction = ConcurrentHashMap.newKeySet();

    public PulseProducer(
            String host,
            int port,
            String clientId,
            short acks,
            int batchSize,
            long lingerMs,
            String transactionalId
    ) throws InterruptedException {
        this.clientId = clientId;
        this.acks = acks;
        this.transactionalId = transactionalId;
        this.networkClient = new NetworkClient(host, port);
        this.networkClient.connect();

        if (batchSize > 0 && lingerMs >= 0 && transactionalId == null) {
            this.batchingEnabled = true;
            this.accumulator = new RecordAccumulator(batchSize, 32 * 1024 * 1024L, lingerMs);
            this.senderThread = Thread.ofVirtual().name("pulse-sender-" + clientId).start(this::runSenderLoop);
        } else {
            this.batchingEnabled = false;
            this.accumulator = null;
            this.senderThread = null;
        }
    }

    public PulseProducer(String host, int port, String clientId, short acks, int batchSize, long lingerMs)
            throws InterruptedException {
        this(host, port, clientId, acks, batchSize, lingerMs, null);
    }

    public PulseProducer(String host, int port, String clientId, short acks) throws InterruptedException {
        this(host, port, clientId, acks, 0, 0, null);
    }

    public PulseProducer(String host, int port, String clientId, String transactionalId) throws InterruptedException {
        this(host, port, clientId, (short) -1, 0, 0, transactionalId);
    }

    public PulseProducer(String host, int port) throws InterruptedException {
        this(host, port, "pulse-producer", (short) 1);
    }

    /**
     * Initializes transactions with the broker transaction coordinator.
     * Assigns a durable producerId and fences any zombie producers with the same transactionalId.
     */
    public synchronized void initTransactions() throws Exception {
        if (transactionalId == null) {
            throw new IllegalStateException("Cannot call initTransactions() on a non-transactional producer");
        }

        int correlationId = networkClient.nextCorrelationId();
        RequestHeader header = new RequestHeader(ApiKeys.INIT_PRODUCER_ID, (short) 1, correlationId, clientId);
        InitProducerIdRequest request = new InitProducerIdRequest(header, transactionalId, 60000);

        InitProducerIdResponse response = (InitProducerIdResponse) networkClient.send(request).get(10, TimeUnit.SECONDS);
        if (response.errorCode() != ErrorCode.NONE) {
            throw new RuntimeException("initTransactions failed with error: " + response.errorCode());
        }

        this.producerId = response.producerId();
        this.producerEpoch = response.producerEpoch();
        this.inTransaction = false;
        this.partitionsInTransaction.clear();
        log.info("Initialized transactions for '{}': producerId={}, epoch={}",
                transactionalId, producerId, producerEpoch);
    }

    public synchronized void beginTransaction() {
        if (transactionalId == null) {
            throw new IllegalStateException("Cannot call beginTransaction() on a non-transactional producer");
        }
        if (producerId == -1L) {
            throw new IllegalStateException("Must call initTransactions() before beginTransaction()");
        }
        if (inTransaction) {
            throw new IllegalStateException("Cannot begin a transaction while one is already in progress");
        }

        this.inTransaction = true;
        this.partitionsInTransaction.clear();
        log.debug("Started transaction for '{}' (producerId={}, epoch={})",
                transactionalId, producerId, producerEpoch);
    }

    public synchronized void commitTransaction() throws Exception {
        if (!inTransaction) {
            throw new IllegalStateException("Cannot commit transaction: not currently in a transaction");
        }

        int correlationId = networkClient.nextCorrelationId();
        RequestHeader header = new RequestHeader(ApiKeys.END_TXN, (short) 1, correlationId, clientId);
        EndTxnRequest request = new EndTxnRequest(header, transactionalId, producerId, producerEpoch, true);

        EndTxnResponse response = (EndTxnResponse) networkClient.send(request).get(10, TimeUnit.SECONDS);
        if (response.errorCode() != ErrorCode.NONE) {
            throw new RuntimeException("commitTransaction failed with error: " + response.errorCode());
        }

        this.inTransaction = false;
        this.partitionsInTransaction.clear();
        log.info("Committed transaction for '{}' (producerId={}, epoch={})",
                transactionalId, producerId, producerEpoch);
    }

    public synchronized void abortTransaction() throws Exception {
        if (!inTransaction) {
            throw new IllegalStateException("Cannot abort transaction: not currently in a transaction");
        }

        int correlationId = networkClient.nextCorrelationId();
        RequestHeader header = new RequestHeader(ApiKeys.END_TXN, (short) 1, correlationId, clientId);
        EndTxnRequest request = new EndTxnRequest(header, transactionalId, producerId, producerEpoch, false);

        EndTxnResponse response = (EndTxnResponse) networkClient.send(request).get(10, TimeUnit.SECONDS);
        if (response.errorCode() != ErrorCode.NONE) {
            throw new RuntimeException("abortTransaction failed with error: " + response.errorCode());
        }

        this.inTransaction = false;
        this.partitionsInTransaction.clear();
        log.info("Aborted transaction for '{}' (producerId={}, epoch={})",
                transactionalId, producerId, producerEpoch);
    }

    public CompletableFuture<RecordMetadata> send(ProducerRecord record) {
        int partition = record.partition() != null ? record.partition() : 0;
        TopicPartition tp = new TopicPartition(record.topic(), partition);

        if (inTransaction) {
            // Register partition with coordinator if not already registered
            if (!partitionsInTransaction.contains(tp)) {
                try {
                    int corrId = networkClient.nextCorrelationId();
                    RequestHeader addHeader = new RequestHeader(ApiKeys.ADD_PARTITIONS_TO_TXN, (short) 1, corrId, clientId);
                    AddPartitionsToTxnRequest addReq = new AddPartitionsToTxnRequest(
                            addHeader, transactionalId, producerId, producerEpoch, List.of(tp));

                    AddPartitionsToTxnResponse addResp = (AddPartitionsToTxnResponse) networkClient.send(addReq).get(5, TimeUnit.SECONDS);
                    ErrorCode ec = addResp.errors().get(tp);
                    if (ec != null && ec != ErrorCode.NONE) {
                        return CompletableFuture.failedFuture(new RuntimeException("AddPartitionsToTxn failed for " + tp + ": " + ec));
                    }
                    partitionsInTransaction.add(tp);
                } catch (Exception e) {
                    return CompletableFuture.failedFuture(e);
                }
            }
        }

        if (batchingEnabled) {
            CompletableFuture<RecordMetadata> future = new CompletableFuture<>();
            try {
                accumulator.append(tp, record, future, Duration.ofSeconds(10));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                future.completeExceptionally(e);
            }
            return future;
        }

        // Direct send mode
        RecordBatch.Builder builder = RecordBatch.builder(0L)
                .append(new Record(-1L, System.currentTimeMillis(), record.key(), record.value(), record.headers()));

        if (inTransaction) {
            builder.producer(producerId, producerEpoch, 0)
                   .transactional(true);
        }

        RecordBatch batch = builder.build();

        int correlationId = networkClient.nextCorrelationId();
        RequestHeader header = new RequestHeader(ApiKeys.PRODUCE, (short) 1, correlationId, clientId);
        ProduceRequest request = new ProduceRequest(header, acks, 5000, Map.of(tp, batch));

        if (acks == 0) {
            networkClient.send(request);
            return CompletableFuture.completedFuture(new RecordMetadata(tp, -1L, System.currentTimeMillis()));
        }

        return networkClient.send(request).thenApply(resp -> {
            ProduceResponse pResp = (ProduceResponse) resp;
            ProduceResponse.PartitionProduceResult result = pResp.responses().get(tp);
            if (result == null) {
                throw new IllegalStateException("Broker omitted response for partition: " + tp);
            }
            if (result.errorCode() != ErrorCode.NONE) {
                throw new RuntimeException("Produce failed with error: " + result.errorCode());
            }
            return new RecordMetadata(tp, result.baseOffset(), result.logAppendTime());
        });
    }

    private void runSenderLoop() {
        while (running.get() || !Thread.currentThread().isInterrupted()) {
            try {
                sendBatches(false);
                Thread.sleep(2);
            } catch (InterruptedException e) {
                break;
            } catch (Throwable t) {
                log.error("Error in producer sender loop", t);
            }
        }
    }

    private void sendBatches(boolean force) {
        if (!batchingEnabled) return;

        do {
            Map<TopicPartition, ProducerBatch> ready = accumulator.drain(System.currentTimeMillis(), force);
            if (ready.isEmpty()) break;

            Map<TopicPartition, RecordBatch> payload = new HashMap<>();
            List<ProducerBatch> batchesInFlight = new ArrayList<>(ready.size());

            for (Map.Entry<TopicPartition, ProducerBatch> entry : ready.entrySet()) {
                payload.put(entry.getKey(), entry.getValue().complete());
                batchesInFlight.add(entry.getValue());
            }

            int correlationId = networkClient.nextCorrelationId();
            RequestHeader header = new RequestHeader(ApiKeys.PRODUCE, (short) 1, correlationId, clientId);
            ProduceRequest request = new ProduceRequest(header, acks, 5000, payload);

            networkClient.send(request).whenComplete((resp, err) -> {
                try {
                    if (err != null) {
                        for (ProducerBatch pb : batchesInFlight) {
                            for (CompletableFuture<RecordMetadata> f : pb.futures()) {
                                f.completeExceptionally(err);
                            }
                        }
                        return;
                    }

                    ProduceResponse pResp = (ProduceResponse) resp;
                    for (ProducerBatch pb : batchesInFlight) {
                        TopicPartition tp = pb.topicPartition();
                        ProduceResponse.PartitionProduceResult result = pResp.responses().get(tp);
                        if (result != null && result.errorCode() == ErrorCode.NONE) {
                            long baseOffset = result.baseOffset();
                            long ts = result.logAppendTime();
                            for (int i = 0; i < pb.futures().size(); i++) {
                                pb.futures().get(i).complete(new RecordMetadata(tp, baseOffset + i, ts));
                            }
                        } else {
                            ErrorCode ec = result != null ? result.errorCode() : ErrorCode.UNKNOWN_SERVER_ERROR;
                            for (CompletableFuture<RecordMetadata> f : pb.futures()) {
                                f.completeExceptionally(new RuntimeException("Produce failed with error: " + ec));
                            }
                        }
                    }
                } finally {
                    for (ProducerBatch pb : batchesInFlight) {
                        accumulator.deallocate(pb);
                    }
                }
            });
        } while (force && accumulator.hasPending());
    }

    public long producerId() {
        return producerId;
    }

    public short producerEpoch() {
        return producerEpoch;
    }

    public boolean inTransaction() {
        return inTransaction;
    }

    public void flush() {
        if (batchingEnabled) {
            sendBatches(true);
        }
    }

    public NetworkClient networkClient() {
        return networkClient;
    }

    public RecordAccumulator accumulator() {
        return accumulator;
    }

    public boolean isBatchingEnabled() {
        return batchingEnabled;
    }

    @Override
    public synchronized void close() {
        if (!running.compareAndSet(true, false)) return;
        flush();
        if (senderThread != null) {
            senderThread.interrupt();
        }
        networkClient.close();
    }
}
