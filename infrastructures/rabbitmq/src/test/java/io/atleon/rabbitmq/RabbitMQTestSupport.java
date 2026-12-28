package io.atleon.rabbitmq;

import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.GetResponse;
import io.atleon.amqp.embedded.EmbeddedAmqpNode;
import io.atleon.util.IOFunction;

import java.io.IOException;
import java.util.Map;
import java.util.UUID;

public final class RabbitMQTestSupport {

    private final Map<String, Object> connectionProperties;

    public RabbitMQTestSupport(EmbeddedAmqpNode embeddedAmqpNode) {
        this(embeddedAmqpNode.rabbitMQConnectionProperties());
    }

    public RabbitMQTestSupport(Map<String, Object> connectionProperties) {
        this.connectionProperties = connectionProperties;
    }

    public RabbitMQConfigSource configSource() {
        return RabbitMQConfigSource.named("test")
                .withAll(connectionProperties)
                .with(AloRabbitMQSender.BODY_SERIALIZER_CONFIG, StringBodySerializer.class.getName())
                .with(AloRabbitMQReceiver.BODY_DESERIALIZER_CONFIG, StringBodyDeserializer.class.getName());
    }

    public String createRandomQueue() {
        try {
            String queue = "queue-" + UUID.randomUUID();
            executeOnChannel(it -> it.queueDeclare(queue, true, false, false, Map.of()));
            return queue;
        } catch (IOException e) {
            throw new IllegalStateException("Failed to create random queue", e);
        }
    }

    public String createRandomDirectExchange() {
        return createRandomExchange(BuiltinExchangeType.DIRECT);
    }

    public String createRandomExchange(BuiltinExchangeType type) {
        try {
            String exchange = "exchange-" + UUID.randomUUID();
            executeOnChannel(it -> it.exchangeDeclare(exchange, type, true, false, false, Map.of()));
            return exchange;
        } catch (IOException e) {
            throw new IllegalStateException("Failed to create random exchange", e);
        }
    }

    public String bindWithRandomRoutingKey(String queue, String exchange) {
        try {
            String routingKey = "key-" + UUID.randomUUID();
            executeOnChannel(it -> it.queueBind(queue, exchange, routingKey));
            return routingKey;
        } catch (IOException e) {
            throw new IllegalStateException("Failed to bind exchange and queue", e);
        }
    }

    public GetResponse getWithoutAck(String queue) throws IOException {
        return executeOnChannel(it -> it.basicGet(queue, false));
    }

    public long countMessages(String queue) throws IOException {
        return executeOnChannel(it -> it.messageCount(queue));
    }

    public <T> T executeOnChannel(IOFunction<Channel, T> function) throws IOException {
        try (Connection connection = newConnection()) {
            return function.apply(connection.createChannel());
        }
    }

    public Connection newConnection() throws IOException {
        ConfiguratorConnectionSupplier connectionSupplier = new ConfiguratorConnectionSupplier();
        connectionSupplier.configure(connectionProperties);
        return connectionSupplier.getConnection();
    }
}
