package io.atleon.rabbitmq;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.GetResponse;
import com.rabbitmq.client.ShutdownSignalException;
import io.atleon.amqp.embedded.EmbeddedAmqpNode;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.AdditionalAnswers;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class RabbitMQSenderTest {

    @AutoClose("stop")
    private static final EmbeddedAmqpNode AMQP_NODE = EmbeddedAmqpNode.start();

    private static final RabbitMQTestSupport RABBIT_MQ_TEST_SUPPORT = new RabbitMQTestSupport(AMQP_NODE);

    private final String queue = RABBIT_MQ_TEST_SUPPORT.createRandomQueue();

    private final String exchange = RABBIT_MQ_TEST_SUPPORT.createRandomDirectExchange();

    private final String routingKey = RABBIT_MQ_TEST_SUPPORT.bindWithRandomRoutingKey(queue, exchange);

    @Test
    public void send_givenSuccessfulSend_expectsProducedMessages() throws IOException {
        String body = UUID.randomUUID().toString();

        RabbitMQSenderMessage<Object> senderMessage = RabbitMQSenderMessage.newBuilder()
                .exchange(exchange)
                .routingKey(routingKey)
                .body(body.getBytes(StandardCharsets.UTF_8))
                .build();

        RabbitMQSenderOptions senderOptions = RabbitMQSenderOptions.newBuilder()
                .connectionProperties(AMQP_NODE.rabbitMQConnectionProperties())
                .build();

        executeOnSender(senderOptions, it -> it.send(senderMessage).block());

        GetResponse result = RABBIT_MQ_TEST_SUPPORT.getWithoutAck(queue);

        assertEquals(body, new String(result.getBody(), StandardCharsets.UTF_8));
    }

    @Test
    public void send_givenFailedSendToNonExistentExchange_expectsError() {
        String body = UUID.randomUUID().toString();

        RabbitMQSenderMessage<Object> senderMessage = RabbitMQSenderMessage.newBuilder()
                .exchange(UUID.randomUUID().toString())
                .routingKey(routingKey)
                .body(body.getBytes(StandardCharsets.UTF_8))
                .build();

        RabbitMQSenderOptions senderOptions = RabbitMQSenderOptions.newBuilder()
                .connectionProperties(AMQP_NODE.rabbitMQConnectionProperties())
                .build();

        Executable send = () ->
                executeOnSender(senderOptions, it -> it.send(senderMessage).block());

        assertThrows(ShutdownSignalException.class, send);
    }

    @Test
    public void sendDelegateError_givenFailedSend_expectsSendResultsToReflectError() {
        String body = UUID.randomUUID().toString();

        RabbitMQSenderMessage<Object> senderMessage = RabbitMQSenderMessage.newBuilder()
                .exchange(exchange)
                .routingKey(routingKey)
                .body(body.getBytes(StandardCharsets.UTF_8))
                .build();

        RabbitMQSenderOptions senderOptions = RabbitMQSenderOptions.newBuilder(RabbitMQSenderTest::newBoomingConnection)
                .build();

        RabbitMQSenderResult<Object> result = executeOnSender(
                senderOptions,
                it -> Mono.just(senderMessage).as(it::sendDelegateError).blockFirst());

        assertNotNull(result);
        assertTrue(result.isFailure());
    }

    private static <T> T executeOnSender(RabbitMQSenderOptions senderOptions, Function<RabbitMQSender, T> function) {
        RabbitMQSender sender = RabbitMQSender.create(senderOptions);
        try {
            return function.apply(sender);
        } finally {
            sender.close();
        }
    }

    private static Connection newBoomingConnection() throws IOException {
        Connection connection = RABBIT_MQ_TEST_SUPPORT.newConnection();
        Connection boomingConnection = mock(Connection.class, AdditionalAnswers.delegatesTo(connection));
        when(boomingConnection.createChannel()).thenAnswer(__ -> newBoomingChannel(connection));
        return boomingConnection;
    }

    private static Channel newBoomingChannel(Connection connection) throws IOException {
        Channel boomingChannel = mock(Channel.class, AdditionalAnswers.delegatesTo(connection.createChannel()));
        doThrow(new IOException("Boom"))
                .when(boomingChannel)
                // exchange, routingKey, mandatory, immediate, properties, body
                .basicPublish(anyString(), anyString(), anyBoolean(), anyBoolean(), any(), any());
        return boomingChannel;
    }
}
