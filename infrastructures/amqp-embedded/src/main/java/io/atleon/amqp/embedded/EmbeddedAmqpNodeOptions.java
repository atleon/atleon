package io.atleon.amqp.embedded;

import org.jspecify.annotations.Nullable;

import java.util.Objects;
import java.util.Optional;

/**
 * Options used to configure {@link EmbeddedAmqpNode}.
 */
public final class EmbeddedAmqpNodeOptions {

    private final @Nullable Integer port;

    private final String username;

    private final String password;

    private EmbeddedAmqpNodeOptions(@Nullable Integer port, String username, String password) {
        this.port = port;
        this.username = username;
        this.password = password;
    }

    public static Builder newBuilder() {
        return new Builder();
    }

    public Optional<Integer> port() {
        return Optional.ofNullable(port);
    }

    public String username() {
        return username;
    }

    public String password() {
        return password;
    }

    public static final class Builder {

        private @Nullable Integer port = null;

        private String username = "guest";

        private String password = "guest";

        private Builder() {}

        public EmbeddedAmqpNodeOptions build() {
            return new EmbeddedAmqpNodeOptions(port, username, password);
        }

        public Builder port(int port) {
            this.port = validatePort(port, "port");
            return this;
        }

        public Builder username(String username) {
            this.username = Objects.requireNonNull(username, "username");
            return this;
        }

        public Builder password(String password) {
            this.password = Objects.requireNonNull(password, "password");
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
