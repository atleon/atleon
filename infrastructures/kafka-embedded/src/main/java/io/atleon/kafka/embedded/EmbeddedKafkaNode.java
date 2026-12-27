package io.atleon.kafka.embedded;

import io.atleon.util.IOConsumer;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.utils.Time;

import java.io.IOException;
import java.io.Writer;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

import kafka.server.KafkaConfig;
import kafka.server.KafkaRaftServer;
import kafka.server.Server;

/**
 * Emulates a locally runnable Kafka node, mainly intended for usage in tests and/or demos.
 * Explicitly <b>NOT</b> intended for production deployment/usage.
 */
public final class EmbeddedKafkaNode {

    private final AbstractConfig kafkaConfig;

    private final Server server;

    private EmbeddedKafkaNode(AbstractConfig kafkaConfig, Server server) {
        this.kafkaConfig = kafkaConfig;
        this.server = server;
    }

    public static EmbeddedKafkaNode start() {
        return start(UnaryOperator.identity());
    }

    public static EmbeddedKafkaNode start(UnaryOperator<EmbeddedKafkaNodeOptions.Builder> customizer) {
        return start(customizer.apply(EmbeddedKafkaNodeOptions.newBuilder()).build());
    }

    public static EmbeddedKafkaNode start(EmbeddedKafkaNodeOptions options) {
        try {
            KafkaConfig kafkaConfig = createKafkaConfig(options);
            Server server = start(() -> new KafkaRaftServer(kafkaConfig, Time.SYSTEM));
            return new EmbeddedKafkaNode(kafkaConfig, server);
        } catch (Exception e) {
            throw new IllegalStateException("Could not start embedded Kafka node", e);
        }
    }

    public void stop() {
        server.shutdown();
    }

    public String createRandomTopicNow(String namePrefix) {
        String name = namePrefix + "-" + Uuid.randomUuid();
        Collection<NewTopic> newTopics = List.of(new NewTopic(name, Optional.empty(), Optional.empty()));
        Map<String, Object> adminProps = Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServersConnect());
        try (Admin admin = Admin.create(adminProps)) {
            admin.createTopics(newTopics).all().get();
        } catch (Exception e) {
            throw new IllegalStateException("Failed to create new topics", e);
        }
        return name;
    }

    public String bootstrapServersConnect() {
        Object advertisedListeners = kafkaConfig.values().get("advertised.listeners");
        Collection<?> advertisedListenerCollection =
                advertisedListeners instanceof Collection<?> collection ? collection : List.of(advertisedListeners);
        return advertisedListenerCollection.stream().map(Objects::toString).collect(Collectors.joining(","));
    }

    AbstractConfig kafkaConfig() {
        return kafkaConfig;
    }

    private static Server start(Supplier<Server> serverSupplier) {
        Server server = serverSupplier.get();
        try {
            server.startup();
            return server;
        } catch (Exception e) {
            server.shutdown();
            throw e;
        }
    }

    /**
     * Creates {@link KafkaConfig} based on bare properties. Code uses raw strings for keys to help
     * maintain backward compatibility. See following classes for hints on property sources:
     * <p>
     * <ul>
     *     <li>{@code org.apache.kafka.coordinator.group.GroupCoordinatorConfig}</li>
     *     <li>{@code org.apache.kafka.coordinator.transaction.TransactionLogConfig}</li>
     *     <li>{@code org.apache.kafka.network.SocketServerConfigs}</li>
     *     <li>{@code org.apache.kafka.raft.QuorumConfig}</li>
     *     <li>{@code org.apache.kafka.server.config.KRaftConfigs}</li>
     *     <li>{@code org.apache.kafka.server.config.ReplicationConfigs}</li>
     *     <li>{@code org.apache.kafka.server.config.ServerLogConfigs}</li>
     * </ul>
     */
    private static KafkaConfig createKafkaConfig(EmbeddedKafkaNodeOptions options) throws IOException {
        // Initialize workspace and allocate resources
        Path logDirectory = createTempDirectory();
        String clusterId = options.clusterId().orElseGet(() -> Uuid.randomUuid().toString());
        writeMetaProperties(logDirectory, options.nodeId(), clusterId);
        Ports ports = Ports.initialize(options);

        Map<String, Object> props = new LinkedHashMap<>();

        // GroupCoordinatorConfig
        props.put("offsets.topic.replication.factor", "1");

        // TransactionLogConfig
        props.put("transaction.state.log.replication.factor", "1");
        props.put("transaction.state.log.min.isr", "1");

        // SocketServerConfigs
        String listeners =
                String.format("PLAINTEXT://localhost:%d,CONTROLLER://localhost:%s", ports.broker(), ports.controller());
        props.put("advertised.listeners", "PLAINTEXT://localhost:" + ports.broker());
        props.put("listener.security.protocol.map", "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT");
        props.put("listeners", listeners);

        // QuorumConfig
        props.put("controller.quorum.voters", String.format("%d@localhost:%d", options.nodeId(), ports.controller()));

        // KRaftConfigs
        props.put("controller.listener.names", "CONTROLLER");
        props.put("node.id", options.nodeId());
        props.put("process.roles", "broker,controller");

        // ReplicationConfigs
        props.put("inter.broker.listener.name", "PLAINTEXT");

        // ServerLogConfigs
        props.put("log.dir", logDirectory.toString());
        props.put("num.partitions", options.numPartitions());

        return new KafkaConfig(props, true);
    }

    /**
     * Writes KRaft meta properties to {@code meta.properties} at provided (log directory) path.
     * Properties are declared in {@code org.apache.kafka.metadata.properties.MetaProperties}.
     */
    private static void writeMetaProperties(Path path, int brokerId, String clusterId) throws IOException {
        try (Writer writer = Files.newBufferedWriter(path.resolve("meta.properties"), StandardCharsets.UTF_8)) {
            Properties properties = new Properties();
            properties.put("broker.id", Integer.toString(brokerId));
            properties.put("cluster.id", clusterId);
            properties.store(writer, "KRaft meta properties");
        }
    }

    private static Path createTempDirectory() throws IOException {
        return Files.createTempDirectory(EmbeddedKafkaNode.class.getSimpleName() + "_" + System.currentTimeMillis());
    }

    private static int getFreeLocalPort(IOConsumer<ServerSocket> serverSocketConsumer) throws IOException {
        ServerSocket serverSocket = new ServerSocket(0);
        int localPort = serverSocket.getLocalPort();
        serverSocketConsumer.accept(serverSocket);
        return localPort;
    }

    private record Ports(int broker, int controller) {

        public static Ports initialize(EmbeddedKafkaNodeOptions options) throws IOException {
            Collection<ServerSocket> createdServerSockets = new ArrayList<>();
            try {
                Integer brokerPort = options.brokerPort().orElse(null);
                if (brokerPort == null) {
                    brokerPort = getFreeLocalPort(createdServerSockets::add);
                }

                int controllerPort = getFreeLocalPort(createdServerSockets::add);

                return new Ports(brokerPort, controllerPort);
            } finally {
                for (ServerSocket serverSocket : createdServerSockets) {
                    try {
                        serverSocket.close();
                    } catch (IOException e) {
                        // Ignored - Should not happen, and even if it does, nothing can be done
                    }
                }
            }
        }
    }
}
