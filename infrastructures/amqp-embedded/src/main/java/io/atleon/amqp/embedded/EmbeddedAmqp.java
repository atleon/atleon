package io.atleon.amqp.embedded;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * @deprecated Use {@link EmbeddedAmqpNode} and stop the process after usage
 */
@Deprecated
public final class EmbeddedAmqp {

    public static final int DEFAULT_PORT = 5672;

    private static final Logger LOGGER = LoggerFactory.getLogger(EmbeddedAmqp.class);

    private static EmbeddedAmqpConfig config;

    public static EmbeddedAmqpConfig start() {
        return start(DEFAULT_PORT);
    }

    public static synchronized EmbeddedAmqpConfig start(int port) {
        return config == null ? config = initializeAmqp(port) : config;
    }

    private static EmbeddedAmqpConfig initializeAmqp(int port) {
        LOGGER.info("BEGINNING STARTUP OF LOCAL AMQP BROKER");
        EmbeddedAmqpNode node = EmbeddedAmqpNode.start(it -> it.port(port));
        LOGGER.info("FINISHED STARTUP OF LOCAL AMQP BROKER");
        return new EmbeddedAmqpConfig(node.host(), node.port(), node.virtualHost(), node.username(), node.password());
    }
}
