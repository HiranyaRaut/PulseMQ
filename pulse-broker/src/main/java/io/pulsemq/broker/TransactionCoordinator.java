package io.pulsemq.broker;

import io.pulsemq.common.ControlRecordType;
import io.pulsemq.common.ErrorCode;
import io.pulsemq.common.RecordBatch;
import io.pulsemq.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Manages transactional ID registration, producer ID/epoch allocation,
 * transaction state transitions (ONGOING, PREPARE_COMMIT, PREPARE_ABORT, COMPLETE),
 * zombie producer fencing, and multi-partition control marker writes.
 */
public class TransactionCoordinator implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(TransactionCoordinator.class);

    public enum TxnState {
        EMPTY,
        ONGOING,
        PREPARE_COMMIT,
        PREPARE_ABORT,
        COMPLETE_COMMIT,
        COMPLETE_ABORT,
        DEAD
    }

    public static class TxnMetadata {
        private final String transactionalId;
        private final long producerId;
        private short producerEpoch;
        private int txnTimeoutMs;
        private TxnState state;
        private final Set<TopicPartition> topicPartitions = ConcurrentHashMap.newKeySet();
        private long lastHeartbeatTime;

        public TxnMetadata(String transactionalId, long producerId, short producerEpoch, int txnTimeoutMs) {
            this.transactionalId = transactionalId;
            this.producerId = producerId;
            this.producerEpoch = producerEpoch;
            this.txnTimeoutMs = txnTimeoutMs;
            this.state = TxnState.EMPTY;
            this.lastHeartbeatTime = System.currentTimeMillis();
        }

        public String transactionalId() { return transactionalId; }
        public long producerId() { return producerId; }
        public short producerEpoch() { return producerEpoch; }
        public TxnState state() { return state; }
        public Set<TopicPartition> topicPartitions() { return topicPartitions; }

        public synchronized void bumpEpoch() {
            this.producerEpoch++;
            this.state = TxnState.EMPTY;
            this.topicPartitions.clear();
            this.lastHeartbeatTime = System.currentTimeMillis();
        }

        public synchronized void transitionTo(TxnState newState) {
            this.state = newState;
            this.lastHeartbeatTime = System.currentTimeMillis();
        }
    }

    private final ReplicaManager replicaManager;
    private final AtomicLong producerIdSequence = new AtomicLong(1000L);
    private final Map<String, TxnMetadata> transactionsByTxnId = new ConcurrentHashMap<>();
    private final Map<Long, TxnMetadata> transactionsByPid = new ConcurrentHashMap<>();
    private final ReentrantLock lock = new ReentrantLock();

    public record InitResult(ErrorCode errorCode, long producerId, short producerEpoch) {}

    public TransactionCoordinator(ReplicaManager replicaManager) {
        this.replicaManager = replicaManager;
    }

    public InitResult initProducerId(String transactionalId, int timeoutMs) {
        if (transactionalId == null || transactionalId.isEmpty()) {
            // Idempotent non-transactional producer
            long pid = producerIdSequence.getAndIncrement();
            return new InitResult(ErrorCode.NONE, pid, (short) 0);
        }

        lock.lock();
        try {
            TxnMetadata meta = transactionsByTxnId.get(transactionalId);
            if (meta == null) {
                long pid = producerIdSequence.getAndIncrement();
                meta = new TxnMetadata(transactionalId, pid, (short) 0, timeoutMs);
                transactionsByTxnId.put(transactionalId, meta);
                transactionsByPid.put(pid, meta);
                log.info("Initialized new transactional ID '{}' with producerId={}, epoch=0", transactionalId, pid);
                return new InitResult(ErrorCode.NONE, pid, (short) 0);
            }

            // Existing transactionalId: fence older producer by bumping epoch
            if (meta.state() == TxnState.ONGOING) {
                log.warn("Fencing zombie producer for transactional ID '{}': aborting ongoing transaction", transactionalId);
                abortOngoingTransaction(meta);
            }

            meta.bumpEpoch();
            log.info("Re-initialized transactional ID '{}' with producerId={}, bumped epoch to {}",
                    transactionalId, meta.producerId(), meta.producerEpoch());
            return new InitResult(ErrorCode.NONE, meta.producerId(), meta.producerEpoch());
        } finally {
            lock.unlock();
        }
    }

    public Map<TopicPartition, ErrorCode> addPartitionsToTxn(
            String transactionalId,
            long producerId,
            short producerEpoch,
            List<TopicPartition> partitions
    ) {
        lock.lock();
        try {
            TxnMetadata meta = transactionsByTxnId.get(transactionalId);
            if (meta == null) {
                return errorMap(partitions, ErrorCode.INVALID_TXN_STATE);
            }

            if (meta.producerId() != producerId || meta.producerEpoch() > producerEpoch) {
                log.warn("Producer fenced on addPartitionsToTxn for '{}': expected epoch {}, received {}",
                        transactionalId, meta.producerEpoch(), producerEpoch);
                return errorMap(partitions, ErrorCode.PRODUCER_FENCED);
            }

            if (meta.producerEpoch() < producerEpoch) {
                return errorMap(partitions, ErrorCode.INVALID_PRODUCER_EPOCH);
            }

            if (meta.state() == TxnState.EMPTY) {
                meta.transitionTo(TxnState.ONGOING);
            } else if (meta.state() != TxnState.ONGOING) {
                return errorMap(partitions, ErrorCode.INVALID_TXN_STATE);
            }

            meta.topicPartitions().addAll(partitions);
            Map<TopicPartition, ErrorCode> result = new HashMap<>();
            for (TopicPartition tp : partitions) {
                result.put(tp, ErrorCode.NONE);
            }
            return result;
        } finally {
            lock.unlock();
        }
    }

    public ErrorCode endTxn(
            String transactionalId,
            long producerId,
            short producerEpoch,
            boolean isCommit
    ) {
        lock.lock();
        try {
            TxnMetadata meta = transactionsByTxnId.get(transactionalId);
            if (meta == null) {
                return ErrorCode.INVALID_TXN_STATE;
            }

            if (meta.producerId() != producerId || meta.producerEpoch() > producerEpoch) {
                log.warn("Producer fenced on endTxn for '{}': expected epoch {}, received {}",
                        transactionalId, meta.producerEpoch(), producerEpoch);
                return ErrorCode.PRODUCER_FENCED;
            }

            if (meta.producerEpoch() < producerEpoch) {
                return ErrorCode.INVALID_PRODUCER_EPOCH;
            }

            if (meta.state() == TxnState.EMPTY) {
                // Ending an empty transaction is a no-op success
                return ErrorCode.NONE;
            }

            if (meta.state() != TxnState.ONGOING) {
                return ErrorCode.INVALID_TXN_STATE;
            }

            meta.transitionTo(isCommit ? TxnState.PREPARE_COMMIT : TxnState.PREPARE_ABORT);

            // Write transaction markers to participating partitions
            ControlRecordType markerType = isCommit ? ControlRecordType.COMMIT : ControlRecordType.ABORT;
            for (TopicPartition tp : meta.topicPartitions()) {
                try {
                    RecordBatch markerBatch = RecordBatch.createEndTxnMarker(
                            0L, 0, producerId, producerEpoch, markerType
                    );
                    replicaManager.appendControlBatch(tp, markerBatch);
                } catch (Exception e) {
                    log.error("Failed to append {} marker for {} on {}", markerType, transactionalId, tp, e);
                    return ErrorCode.UNKNOWN_SERVER_ERROR;
                }
            }

            meta.transitionTo(isCommit ? TxnState.COMPLETE_COMMIT : TxnState.COMPLETE_ABORT);
            meta.topicPartitions().clear();
            meta.transitionTo(TxnState.EMPTY);

            log.info("Transaction for '{}' successfully {}ed (producerId={}, epoch={})",
                    transactionalId, isCommit ? "commit" : "abort", producerId, producerEpoch);
            return ErrorCode.NONE;
        } finally {
            lock.unlock();
        }
    }

    private void abortOngoingTransaction(TxnMetadata meta) {
        for (TopicPartition tp : meta.topicPartitions()) {
            try {
                RecordBatch marker = RecordBatch.createEndTxnMarker(
                        0L, 0, meta.producerId(), meta.producerEpoch(), ControlRecordType.ABORT
                );
                replicaManager.appendControlBatch(tp, marker);
            } catch (Exception e) {
                log.error("Failed to append abort marker during zombie fencing for {}", tp, e);
            }
        }
        meta.topicPartitions().clear();
    }

    private static Map<TopicPartition, ErrorCode> errorMap(List<TopicPartition> partitions, ErrorCode code) {
        Map<TopicPartition, ErrorCode> map = new HashMap<>();
        for (TopicPartition tp : partitions) {
            map.put(tp, code);
        }
        return map;
    }

    public TxnMetadata getTransactionMetadata(String transactionalId) {
        return transactionsByTxnId.get(transactionalId);
    }

    @Override
    public void close() {
        transactionsByTxnId.clear();
        transactionsByPid.clear();
    }
}
