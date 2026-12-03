package io.pulsemq.broker;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.concurrent.CountDownLatch;

/**
 * Standalone runnable entrypoint for containerized and bare-metal PulseMQ deployments.
 */
public final class PulseBrokerMain {

    private static final Logger log = LoggerFactory.getLogger(PulseBrokerMain.class);

    private PulseBrokerMain() {}

    public static void main(String[] args) throws Exception {
        int brokerId = intEnv("PULSEMQ_BROKER_ID", 1);
        String host = strEnv("PULSEMQ_HOST", "0.0.0.0");
        int port = intEnv("PULSEMQ_PORT", BrokerConfig.DEFAULT_PORT);
        int gatewayPort = intEnv("PULSEMQ_GATEWAY_PORT", BrokerConfig.DEFAULT_GATEWAY_PORT);
        int metricsPort = intEnv("PULSEMQ_METRICS_PORT", BrokerConfig.DEFAULT_METRICS_PORT);
        File logDir = new File(strEnv("PULSEMQ_LOG_DIR", "./pulsemq-data"));
        boolean authEnabled = Boolean.parseBoolean(strEnv("PULSEMQ_AUTH_ENABLED", "false"));
        String apiKeysSpec = System.getenv("PULSEMQ_API_KEYS");
        long lagThreshold = Long.parseLong(strEnv("PULSEMQ_AGENT_LAG_THRESHOLD", "50"));

        BrokerConfig config = new BrokerConfig(
                brokerId, host, port, logDir,
                BrokerConfig.DEFAULT_PARTITIONS,
                BrokerConfig.DEFAULT_REPLICATION_FACTOR,
                BrokerConfig.DEFAULT_MIN_INSYNC_REPLICAS,
                BrokerConfig.DEFAULT_REPLICA_LAG_TIME_MAX_MS,
                true, metricsPort,
                true, gatewayPort
        );

        PulseServer server = new PulseServer(config);
        if (apiKeysSpec != null && !apiKeysSpec.isBlank()) {
            server.authService().loadFromSpec(apiKeysSpec);
            server.authService().setEnabled(true);
        } else {
            server.authService().setEnabled(authEnabled);
        }
        server.lagAdvisorAgent().setLagThreshold(lagThreshold);

        CountDownLatch shutdownLatch = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Received shutdown signal; stopping PulseMQ Broker [{}]...", brokerId);
            server.close();
            shutdownLatch.countDown();
        }, "pulsemq-shutdown-hook"));

        server.start();
        log.info("PulseMQ ready | TCP={} | Gateway=http://{}:{} | Metrics=http://{}:{}/metrics | Auth={}",
                server.boundPort(), host, server.gatewayPort(), host, server.metricsPort(),
                server.authService().isEnabled());
        shutdownLatch.await();
    }

    private static String strEnv(String key, String fallback) {
        String v = System.getenv(key);
        return (v == null || v.isBlank()) ? fallback : v.trim();
    }

    private static int intEnv(String key, int fallback) {
        String v = System.getenv(key);
        return (v == null || v.isBlank()) ? fallback : Integer.parseInt(v.trim());
    }
}
