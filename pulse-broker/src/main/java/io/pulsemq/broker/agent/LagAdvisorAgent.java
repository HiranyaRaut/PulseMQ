package io.pulsemq.broker.agent;

import io.pulsemq.broker.GroupCoordinator;
import io.pulsemq.common.TopicPartition;
import io.pulsemq.protocol.ApiKeys;
import io.pulsemq.protocol.OffsetCommitRequest;
import io.pulsemq.protocol.RequestHeader;
import io.pulsemq.storage.LogManager;
import io.pulsemq.storage.PartitionLog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Background observability agent that monitors consumer group lag across partitions
 * and proposes remediations requiring explicit human operator approval before execution.
 */
public class LagAdvisorAgent implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(LagAdvisorAgent.class);

    public enum ProposalStatus {
        PENDING_APPROVAL,
        EXECUTED,
        REJECTED
    }

    public record AgentProposal(
            String id,
            String groupId,
            String topic,
            int partition,
            long observedLag,
            long committedOffset,
            long targetOffset,
            String action,
            String rationale,
            ProposalStatus status,
            long createdAtMs,
            Long decidedAtMs,
            String decidedBy,
            String decisionNote
    ) {
        public Map<String, Object> toMap() {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("id", id);
            m.put("groupId", groupId);
            m.put("topic", topic);
            m.put("partition", partition);
            m.put("observedLag", observedLag);
            m.put("committedOffset", committedOffset);
            m.put("targetOffset", targetOffset);
            m.put("action", action);
            m.put("rationale", rationale);
            m.put("status", status.name());
            m.put("createdAtMs", createdAtMs);
            if (decidedAtMs != null) m.put("decidedAtMs", decidedAtMs);
            if (decidedBy != null) m.put("decidedBy", decidedBy);
            if (decisionNote != null) m.put("decisionNote", decisionNote);
            return m;
        }
    }

    private final GroupCoordinator groupCoordinator;
    private final LogManager logManager;
    private final AtomicLong lagThreshold = new AtomicLong(50L);
    private final AtomicInteger seq = new AtomicInteger(1);
    private final ConcurrentMap<String, AgentProposal> proposals = new ConcurrentHashMap<>();
    private final ScheduledExecutorService scheduler;
    private volatile long lastScanMs = 0L;

    public LagAdvisorAgent(GroupCoordinator groupCoordinator, LogManager logManager) {
        this.groupCoordinator = groupCoordinator;
        this.logManager = logManager;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "pulse-lag-advisor-agent");
            t.setDaemon(true);
            return t;
        });
        this.scheduler.scheduleAtFixedRate(this::evaluateLag, 2, 2, TimeUnit.SECONDS);
    }

    public void setLagThreshold(long threshold) {
        if (threshold < 1) throw new IllegalArgumentException("Lag threshold must be >= 1");
        this.lagThreshold.set(threshold);
    }

    public long lagThreshold() {
        return lagThreshold.get();
    }

    public long lastScanMs() {
        return lastScanMs;
    }

    /**
     * Scans consumer group committed offsets vs partition log end offsets.
     * Never mutates offsets autonomously; raises PENDING_APPROVAL proposals for human review.
     */
    public synchronized List<AgentProposal> evaluateLag() {
        lastScanMs = System.currentTimeMillis();
        if (groupCoordinator == null || logManager == null) {
            return Collections.emptyList();
        }

        long threshold = lagThreshold.get();
        List<AgentProposal> newlyCreated = new ArrayList<>();

        for (GroupCoordinator.GroupMetadata group : groupCoordinator.groups().values()) {
            String groupId = group.groupId();
            for (Map.Entry<TopicPartition, Long> entry : group.committedOffsets().entrySet()) {
                TopicPartition tp = entry.getKey();
                if (tp.topic().startsWith("__")) continue;

                long committed = entry.getValue();
                PartitionLog pLog = logManager.getLog(tp);
                if (pLog == null) continue;

                long leo = pLog.logEndOffset();
                long hw = pLog.highWatermark();
                long lag = Math.max(0L, leo - committed);

                if (lag >= threshold && !hasPendingProposal(groupId, tp)) {
                    String id = "prop-" + seq.getAndIncrement();
                    long target = Math.max(committed, hw);
                    String rationale = String.format(
                            "Consumer group '%s' on %s lags %d records (committed=%d, LEO=%d, threshold=%d). "
                                    + "Human approval required before advancing checkpoint to HW=%d.",
                            groupId, tp, lag, committed, leo, threshold, target
                    );
                    AgentProposal proposal = new AgentProposal(
                            id,
                            groupId,
                            tp.topic(),
                            tp.partition(),
                            lag,
                            committed,
                            target,
                            "FAST_FORWARD_OFFSET_TO_HW",
                            rationale,
                            ProposalStatus.PENDING_APPROVAL,
                            System.currentTimeMillis(),
                            null,
                            null,
                            null
                    );
                    proposals.put(id, proposal);
                    newlyCreated.add(proposal);
                    log.info("LagAdvisorAgent proposed {}: {}", id, rationale);
                }
            }
        }
        return newlyCreated;
    }

    private boolean hasPendingProposal(String groupId, TopicPartition tp) {
        for (AgentProposal p : proposals.values()) {
            if (p.status() == ProposalStatus.PENDING_APPROVAL
                    && p.groupId().equals(groupId)
                    && p.topic().equals(tp.topic())
                    && p.partition() == tp.partition()) {
                return true;
            }
        }
        return false;
    }

    public List<AgentProposal> listProposals() {
        List<AgentProposal> list = new ArrayList<>(proposals.values());
        list.sort(Comparator.comparingLong(AgentProposal::createdAtMs).reversed());
        return list;
    }

    public AgentProposal getProposal(String id) {
        return proposals.get(id);
    }

    public synchronized Optional<AgentProposal> approveProposal(String proposalId, String operator, String note) {
        AgentProposal existing = proposals.get(proposalId);
        if (existing == null) {
            return Optional.empty();
        }
        if (existing.status() != ProposalStatus.PENDING_APPROVAL) {
            throw new IllegalStateException("Proposal " + proposalId + " already decided: " + existing.status());
        }

        // Execute approved offset fast-forward safely via GroupCoordinator
        TopicPartition tp = new TopicPartition(existing.topic(), existing.partition());
        PartitionLog pLog = logManager.getLog(tp);
        long execOffset = pLog != null ? Math.max(existing.targetOffset(), pLog.highWatermark()) : existing.targetOffset();

        RequestHeader header = new RequestHeader(ApiKeys.OFFSET_COMMIT, (short) 1, 0, "lag-advisor-agent");
        OffsetCommitRequest commitReq = new OffsetCommitRequest(
                header,
                existing.groupId(),
                0,
                "lag-advisor-approved",
                Map.of(tp, new OffsetCommitRequest.PartitionCommitData(execOffset, "approved-by:" + operator))
        );
        groupCoordinator.handleOffsetCommit(commitReq);

        AgentProposal updated = new AgentProposal(
                existing.id(),
                existing.groupId(),
                existing.topic(),
                existing.partition(),
                existing.observedLag(),
                existing.committedOffset(),
                execOffset,
                existing.action(),
                existing.rationale(),
                ProposalStatus.EXECUTED,
                existing.createdAtMs(),
                System.currentTimeMillis(),
                operator != null && !operator.isBlank() ? operator : "operator",
                note != null ? note : "Approved by human operator"
        );
        proposals.put(proposalId, updated);
        log.info("Proposal {} APPROVED & EXECUTED by '{}': group='{}' {} offset {} -> {}",
                proposalId, updated.decidedBy(), existing.groupId(), tp, existing.committedOffset(), execOffset);
        return Optional.of(updated);
    }

    public synchronized Optional<AgentProposal> rejectProposal(String proposalId, String operator, String note) {
        AgentProposal existing = proposals.get(proposalId);
        if (existing == null) {
            return Optional.empty();
        }
        if (existing.status() != ProposalStatus.PENDING_APPROVAL) {
            throw new IllegalStateException("Proposal " + proposalId + " already decided: " + existing.status());
        }

        AgentProposal updated = new AgentProposal(
                existing.id(),
                existing.groupId(),
                existing.topic(),
                existing.partition(),
                existing.observedLag(),
                existing.committedOffset(),
                existing.targetOffset(),
                existing.action(),
                existing.rationale(),
                ProposalStatus.REJECTED,
                existing.createdAtMs(),
                System.currentTimeMillis(),
                operator != null && !operator.isBlank() ? operator : "operator",
                note != null ? note : "Rejected by human operator"
        );
        proposals.put(proposalId, updated);
        log.info("Proposal {} REJECTED by '{}'", proposalId, updated.decidedBy());
        return Optional.of(updated);
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
    }
}
