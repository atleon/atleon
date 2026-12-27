package io.atleon.kafka.embedded;

/**
 * @deprecated Use {@link EmbeddedKafkaNode} and stop the process after usage
 */
@Deprecated
public final class EmbeddedKafka {

    public static final int DEFAULT_PORT = 9092;

    private static EmbeddedKafkaConfig config;

    private EmbeddedKafka() {}

    public static String startAndGetBootstrapServersConnect() {
        return start(DEFAULT_PORT).getConnect();
    }

    public static String startAndGetBootstrapServersConnect(int port) {
        return start(port).getConnect();
    }

    public static EmbeddedKafkaConfig start() {
        return start(DEFAULT_PORT);
    }

    public static synchronized EmbeddedKafkaConfig start(int port) {
        return config == null ? config = initializeKafka(port) : config;
    }

    private static EmbeddedKafkaConfig initializeKafka(int port) {
        EmbeddedKafkaNodeOptions nodeOptions = EmbeddedKafkaNodeOptions.newBuilder()
                .nodeId(1)
                .clusterId("YCVE88x9RCiCfSDkQ0v9nQ")
                .brokerPort(port)
                .numPartitions(10)
                .build();
        EmbeddedKafkaNode node = EmbeddedKafkaNode.start(nodeOptions);
        return EmbeddedKafkaConfig.fromKafkaConfig(node.kafkaConfig());
    }
}
