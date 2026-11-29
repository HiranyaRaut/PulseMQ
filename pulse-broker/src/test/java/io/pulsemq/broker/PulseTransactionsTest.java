package io.pulsemq.broker;

import io.pulsemq.client.ConsumerRecord;
import io.pulsemq.client.ProducerRecord;
import io.pulsemq.client.PulseConsumer;
import io.pulsemq.client.PulseProducer;
import io.pulsemq.client.RecordMetadata;
import io.pulsemq.common.IsolationLevel;
import io.pulsemq.common.TopicPartition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PulseTransactionsTest {

    @TempDir
    Path tempDir;

    private PulseServer server;

    @BeforeEach
    void setUp() throws Exception {
        File dataDir = tempDir.resolve("broker-data").toFile();
        BrokerConfig config = new BrokerConfig(
                1, "127.0.0.1", 0, dataDir, 1, 1, 1, 10000L
        );
        server = new PulseServer(config);
        server.start();
    }

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.close();
        }
    }

    @Test
    @DisplayName("Transaction commit: messages are hidden from READ_COMMITTED until committed, then visible")
    void testCommittedTransactionVisibilityWithReadCommitted() throws Exception {
        String topic = "tx-commit-stream";
        TopicPartition tp = new TopicPartition(topic, 0);

        // Configure partition on broker
        server.replicaManager().becomeLeaderOrFollower(tp, 1, 0, List.of(1));

        try (PulseProducer producer = new PulseProducer("127.0.0.1", server.boundPort(), "tx-client-1", "tx-id-1");
             PulseConsumer uncommittedConsumer = new PulseConsumer("127.0.0.1", server.boundPort(), "uncommitted-grp", IsolationLevel.READ_UNCOMMITTED);
             PulseConsumer committedConsumer = new PulseConsumer("127.0.0.1", server.boundPort(), "committed-grp", IsolationLevel.READ_COMMITTED)) {

            uncommittedConsumer.assign(tp);
            committedConsumer.assign(tp);

            // 1. Initialize transactions
            producer.initTransactions();
            assertThat(producer.producerId()).isGreaterThan(0L);
            assertThat(producer.producerEpoch()).isEqualTo((short) 0);

            // 2. Begin transaction and publish 5 messages
            producer.beginTransaction();
            for (int i = 0; i < 5; i++) {
                RecordMetadata rm = producer.send(new ProducerRecord(topic, "k-" + i, "v-" + i)).get(5, TimeUnit.SECONDS);
                assertThat(rm.offset()).isEqualTo(i);
            }

            // 3. READ_UNCOMMITTED consumer can see the messages immediately
            List<ConsumerRecord> uncommittedBatch = uncommittedConsumer.poll(Duration.ofMillis(300));
            assertThat(uncommittedBatch).hasSize(5);

            // 4. READ_COMMITTED consumer sees ZERO messages because transaction is uncommitted
            List<ConsumerRecord> committedBefore = committedConsumer.poll(Duration.ofMillis(300));
            assertThat(committedBefore).isEmpty();

            // 5. Commit the transaction
            producer.commitTransaction();

            // 6. READ_COMMITTED consumer now reads all 5 committed messages
            List<ConsumerRecord> committedAfter = new ArrayList<>();
            int attempts = 0;
            while (committedAfter.size() < 5 && attempts++ < 10) {
                committedAfter.addAll(committedConsumer.poll(Duration.ofMillis(300)));
            }

            assertThat(committedAfter).hasSize(5);
            for (int i = 0; i < 5; i++) {
                ConsumerRecord r = committedAfter.get(i);
                assertThat(r.offset()).isEqualTo(i);
                assertThat(r.keyAsString()).isEqualTo("k-" + i);
                assertThat(r.valueAsString()).isEqualTo("v-" + i);
            }
        }
    }

    @Test
    @DisplayName("Transaction abort: aborted messages are completely hidden from READ_COMMITTED consumers")
    void testAbortedTransactionIsolation() throws Exception {
        String topic = "tx-abort-stream";
        TopicPartition tp = new TopicPartition(topic, 0);

        server.replicaManager().becomeLeaderOrFollower(tp, 1, 0, List.of(1));

        try (PulseProducer producer = new PulseProducer("127.0.0.1", server.boundPort(), "tx-client-2", "tx-id-2");
             PulseConsumer committedConsumer = new PulseConsumer("127.0.0.1", server.boundPort(), "committed-grp-2", IsolationLevel.READ_COMMITTED)) {

            committedConsumer.assign(tp);

            producer.initTransactions();

            // 1. Begin transaction, publish 4 messages, then ABORT
            producer.beginTransaction();
            for (int i = 0; i < 4; i++) {
                producer.send(new ProducerRecord(topic, "abort-k-" + i, "abort-v-" + i)).get(5, TimeUnit.SECONDS);
            }
            producer.abortTransaction();

            // 2. READ_COMMITTED consumer must see ZERO records
            List<ConsumerRecord> readAfterAbort = committedConsumer.poll(Duration.ofMillis(400));
            assertThat(readAfterAbort).isEmpty();

            // 3. Begin new transaction, publish 3 messages, then COMMIT
            producer.beginTransaction();
            for (int i = 0; i < 3; i++) {
                producer.send(new ProducerRecord(topic, "commit-k-" + i, "commit-v-" + i)).get(5, TimeUnit.SECONDS);
            }
            producer.commitTransaction();

            // 4. READ_COMMITTED consumer reads ONLY the 3 committed messages
            List<ConsumerRecord> readCommitted = new ArrayList<>();
            int attempts = 0;
            while (readCommitted.size() < 3 && attempts++ < 10) {
                readCommitted.addAll(committedConsumer.poll(Duration.ofMillis(300)));
            }

            assertThat(readCommitted).hasSize(3);
            for (int i = 0; i < 3; i++) {
                ConsumerRecord r = readCommitted.get(i);
                assertThat(r.keyAsString()).isEqualTo("commit-k-" + i);
                assertThat(r.valueAsString()).isEqualTo("commit-v-" + i);
            }
        }
    }

    @Test
    @DisplayName("Atomic multi-partition transaction: writes across multiple partitions commit atomically")
    void testMultiPartitionAtomicTransaction() throws Exception {
        String topic = "tx-multi-stream";
        TopicPartition tp0 = new TopicPartition(topic, 0);
        TopicPartition tp1 = new TopicPartition(topic, 1);

        server.replicaManager().becomeLeaderOrFollower(tp0, 1, 0, List.of(1));
        server.replicaManager().becomeLeaderOrFollower(tp1, 1, 0, List.of(1));

        try (PulseProducer producer = new PulseProducer("127.0.0.1", server.boundPort(), "tx-client-3", "tx-id-multi");
             PulseConsumer consumer0 = new PulseConsumer("127.0.0.1", server.boundPort(), "grp-p0", IsolationLevel.READ_COMMITTED);
             PulseConsumer consumer1 = new PulseConsumer("127.0.0.1", server.boundPort(), "grp-p1", IsolationLevel.READ_COMMITTED)) {

            consumer0.assign(tp0);
            consumer1.assign(tp1);

            producer.initTransactions();
            producer.beginTransaction();

            // Publish to partition 0
            for (int i = 0; i < 3; i++) {
                producer.send(new ProducerRecord(topic, 0, "p0-k-" + i, "p0-v-" + i)).get(5, TimeUnit.SECONDS);
            }

            // Publish to partition 1
            for (int i = 0; i < 3; i++) {
                producer.send(new ProducerRecord(topic, 1, "p1-k-" + i, "p1-v-" + i)).get(5, TimeUnit.SECONDS);
            }

            // Before commit, both partitions return 0 records
            assertThat(consumer0.poll(Duration.ofMillis(200))).isEmpty();
            assertThat(consumer1.poll(Duration.ofMillis(200))).isEmpty();

            // Commit atomic multi-partition transaction
            producer.commitTransaction();

            // Both partitions now deliver all 3 committed records
            List<ConsumerRecord> recs0 = new ArrayList<>();
            List<ConsumerRecord> recs1 = new ArrayList<>();
            int attempts = 0;
            while ((recs0.size() < 3 || recs1.size() < 3) && attempts++ < 10) {
                recs0.addAll(consumer0.poll(Duration.ofMillis(200)));
                recs1.addAll(consumer1.poll(Duration.ofMillis(200)));
            }

            assertThat(recs0).hasSize(3);
            assertThat(recs1).hasSize(3);
            for (int i = 0; i < 3; i++) {
                assertThat(recs0.get(i).keyAsString()).isEqualTo("p0-k-" + i);
                assertThat(recs1.get(i).keyAsString()).isEqualTo("p1-k-" + i);
            }
        }
    }

    @Test
    @DisplayName("Zombie producer fencing: older producer instance is fenced when newer instance connects")
    void testZombieProducerFencing() throws Exception {
        String topic = "tx-fence-stream";
        TopicPartition tp = new TopicPartition(topic, 0);

        server.replicaManager().becomeLeaderOrFollower(tp, 1, 0, List.of(1));

        String sharedTxId = "tx-shared-workstation";

        // Producer 1 connects and initializes
        PulseProducer producer1 = new PulseProducer("127.0.0.1", server.boundPort(), "tx-client-p1", sharedTxId);
        producer1.initTransactions();
        assertThat(producer1.producerEpoch()).isEqualTo((short) 0);
        long sharedPid = producer1.producerId();

        // Producer 2 connects with the SAME transactionalId (simulating failover / restart)
        PulseProducer producer2 = new PulseProducer("127.0.0.1", server.boundPort(), "tx-client-p2", sharedTxId);
        producer2.initTransactions();
        assertThat(producer2.producerId()).isEqualTo(sharedPid);
        assertThat(producer2.producerEpoch()).isEqualTo((short) 1); // Epoch bumped!

        // Producer 1 attempts to begin transaction and send: should be fenced!
        producer1.beginTransaction();
        assertThatThrownBy(() -> producer1.send(new ProducerRecord(topic, "k", "v")).get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("PRODUCER_FENCED");

        // Producer 2 can send and commit without issue
        producer2.beginTransaction();
        producer2.send(new ProducerRecord(topic, "fence-k", "fence-v")).get(5, TimeUnit.SECONDS);
        producer2.commitTransaction();

        try (PulseConsumer consumer = new PulseConsumer("127.0.0.1", server.boundPort(), "grp-fence", IsolationLevel.READ_COMMITTED)) {
            consumer.assign(tp);
            List<ConsumerRecord> records = new ArrayList<>();
            int attempts = 0;
            while (records.size() < 1 && attempts++ < 10) {
                records.addAll(consumer.poll(Duration.ofMillis(200)));
            }
            assertThat(records).hasSize(1);
            assertThat(records.get(0).valueAsString()).isEqualTo("fence-v");
        }

        producer1.close();
        producer2.close();
    }
}
