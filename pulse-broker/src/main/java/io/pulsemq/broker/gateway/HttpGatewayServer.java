package io.pulsemq.broker.gateway;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.websocketx.WebSocketServerProtocolConfig;
import io.netty.handler.codec.http.websocketx.WebSocketServerProtocolHandler;
import io.pulsemq.broker.BrokerConfig;
import io.pulsemq.broker.GroupCoordinator;
import io.pulsemq.broker.ReplicaManager;
import io.pulsemq.broker.metrics.BrokerMetrics;
import io.pulsemq.broker.schema.SchemaRegistry;
import io.pulsemq.consensus.ClusterMetadataController;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.net.InetSocketAddress;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Netty HTTP/1.1, Server-Sent Events (SSE), and WebSocket gateway server
 * bridging browser/HTTP clients directly to PulseMQ storage and metadata engines.
 */
public class HttpGatewayServer implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(HttpGatewayServer.class);

    private final BrokerConfig config;
    private final ReplicaManager replicaManager;
    private final GroupCoordinator groupCoordinator;
    private final ClusterMetadataController metadataController;
    private final BrokerMetrics metrics;
    private final SchemaRegistry schemaRegistry;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicInteger activeWebSockets = new AtomicInteger(0);
    private final AtomicInteger activeSseStreams = new AtomicInteger(0);
    private final ExecutorService virtualExecutor = Executors.newVirtualThreadPerTaskExecutor();

    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    private Channel serverChannel;
    private volatile int boundPort;

    public HttpGatewayServer(
            BrokerConfig config,
            ReplicaManager replicaManager,
            GroupCoordinator groupCoordinator,
            ClusterMetadataController metadataController,
            BrokerMetrics metrics
    ) {
        this(config, replicaManager, groupCoordinator, metadataController, metrics, null);
    }

    public HttpGatewayServer(
            BrokerConfig config,
            ReplicaManager replicaManager,
            GroupCoordinator groupCoordinator,
            ClusterMetadataController metadataController,
            BrokerMetrics metrics,
            SchemaRegistry schemaRegistry
    ) {
        this.config = config;
        this.replicaManager = replicaManager;
        this.groupCoordinator = groupCoordinator;
        this.metadataController = metadataController;
        this.metrics = metrics;
        this.schemaRegistry = schemaRegistry;
    }

    public synchronized void start() throws InterruptedException {
        if (running.get()) return;

        bossGroup = new NioEventLoopGroup(1);
        workerGroup = new NioEventLoopGroup();

        WebSocketServerProtocolConfig wsConfig = WebSocketServerProtocolConfig.newBuilder()
                .websocketPath("/v1/ws")
                .checkStartsWith(true)
                .allowExtensions(true)
                .maxFramePayloadLength(16 * 1024 * 1024)
                .build();

        ServerBootstrap bootstrap = new ServerBootstrap();
        bootstrap.group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel.class)
                .option(ChannelOption.SO_REUSEADDR, true)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childOption(ChannelOption.SO_KEEPALIVE, true)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ch.pipeline().addLast("httpCodec", new HttpServerCodec());
                        ch.pipeline().addLast("aggregator", new HttpObjectAggregator(16 * 1024 * 1024));
                        ch.pipeline().addLast("wsProtocol", new WebSocketServerProtocolHandler(wsConfig));
                        ch.pipeline().addLast("gatewayHandler", new HttpGatewayHandler(
                                config,
                                replicaManager,
                                groupCoordinator,
                                metadataController,
                                metrics,
                                schemaRegistry,
                                virtualExecutor,
                                activeWebSockets,
                                activeSseStreams,
                                running,
                                boundPort
                        ));
                    }
                });

        ChannelFuture future = bootstrap.bind(config.host(), config.gatewayPort()).sync();
        this.serverChannel = future.channel();
        this.boundPort = ((InetSocketAddress) serverChannel.localAddress()).getPort();
        this.running.set(true);

        log.info("PulseMQ HTTP & WebSocket Gateway started on http://{}:{} (WS: ws://{}:{}/v1/ws)",
                config.host(), boundPort, config.host(), boundPort);
    }

    public int boundPort() {
        return boundPort;
    }

    public boolean isRunning() {
        return running.get();
    }

    public int activeWebSockets() {
        return activeWebSockets.get();
    }

    public int activeSseStreams() {
        return activeSseStreams.get();
    }

    @Override
    public synchronized void close() {
        if (!running.compareAndSet(true, false)) return;

        if (serverChannel != null) {
            try {
                serverChannel.close().sync();
            } catch (Exception ignored) {}
        }
        if (workerGroup != null) {
            workerGroup.shutdownGracefully();
        }
        if (bossGroup != null) {
            bossGroup.shutdownGracefully();
        }
        virtualExecutor.shutdownNow();
        log.info("PulseMQ HTTP & WebSocket Gateway stopped.");
    }
}
