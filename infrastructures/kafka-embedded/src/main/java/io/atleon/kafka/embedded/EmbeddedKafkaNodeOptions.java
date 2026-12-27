package io.atleon.kafka.embedded;

import org.jspecify.annotations.Nullable;

import java.util.Optional;

/**
 * Options used to configure {@link EmbeddedKafkaNode}.
 */
public final class EmbeddedKafkaNodeOptions {

    private final int nodeId;

    private final @Nullable String clusterId;

    private final @Nullable Integer brokerPort;

    private final int numPartitions;

    private EmbeddedKafkaNodeOptions(
            int nodeId, @Nullable String clusterId, @Nullable Integer brokerPort, int numPartitions) {
        this.nodeId = nodeId;
        this.clusterId = clusterId;
        this.brokerPort = brokerPort;
        this.numPartitions = numPartitions;
    }

    public static Builder newBuilder() {
        return new Builder();
    }

    public int nodeId() {
        return nodeId;
    }

    public Optional<String> clusterId() {
        return Optional.ofNullable(clusterId);
    }

    public Optional<Integer> brokerPort() {
        return Optional.ofNullable(brokerPort);
    }

    public int numPartitions() {
        return numPartitions;
    }

    public static final class Builder {

        private int nodeId = 0;

        private @Nullable String clusterId = null;

        private @Nullable Integer brokerPort = null;

        private int numPartitions = 12;

        private Builder() {}

        public EmbeddedKafkaNodeOptions build() {
            return new EmbeddedKafkaNodeOptions(nodeId, clusterId, brokerPort, numPartitions);
        }

        public Builder nodeId(int nodeId) {
            this.nodeId = validateInRange(nodeId, 0, Integer.MAX_VALUE, "nodeId");
            return this;
        }

        public Builder clusterId(String clusterId) {
            this.clusterId = clusterId;
            return this;
        }

        public Builder brokerPort(int brokerPort) {
            this.brokerPort = validatePort(brokerPort, "brokerPort");
            return this;
        }

        public Builder numPartitions(int numPartitions) {
            this.numPartitions = validateInRange(numPartitions, 1, Integer.MAX_VALUE, "numPartitions");
            return this;
        }

        private static int validatePort(int value, String name) {
            return validateInRange(value, 1, 65_535, name);
        }

        private static int validateInRange(int value, int min, int max, String name) {
            if (value < min || value > max) {
                throw new IllegalArgumentException(String.format("%s must be in range [%d, %d]", name, min, max));
            }
            return value;
        }
    }
}
