package io.atleon.rabbitmq;

import io.atleon.amqp.embedded.EmbeddedAmqpNode;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;

class RabbitMQReceiverTest {

    @AutoClose("stop")
    private static final EmbeddedAmqpNode AMQP_NODE = EmbeddedAmqpNode.start();

    private static final RabbitMQTestSupport RABBIT_MQ_TEST_SUPPORT = new RabbitMQTestSupport(AMQP_NODE);

    private final String queue = RABBIT_MQ_TEST_SUPPORT.createRandomQueue();

    private final String exchange = RABBIT_MQ_TEST_SUPPORT.createRandomDirectExchange();

    private final String routingKey = RABBIT_MQ_TEST_SUPPORT.bindWithRandomRoutingKey(queue, exchange);

    @Test
    public void receiveManual_givenMessageSettledWithAck_expectsProcessingContinuation() throws IOException {
        String bodyText1 = "data1";
        String bodyText2 = "data2";

        RabbitMQSenderMessage<Object> message1 = RabbitMQSenderMessage.newBuilder()
                .exchange(exchange)
                .routingKey(routingKey)
                .body(bodyText1.getBytes(StandardCharsets.UTF_8))
                .build();
        RabbitMQSenderMessage<Object> message2 = RabbitMQSenderMessage.newBuilder()
                .exchange(exchange)
                .routingKey(routingKey)
                .body(bodyText2.getBytes(StandardCharsets.UTF_8))
                .build();

        sendMessages(message1, message2);

        RabbitMQReceiverOptions options = RabbitMQReceiverOptions.newBuilder()
                .connectionProperties(AMQP_NODE.rabbitMQConnectionProperties())
                .build();

        RabbitMQReceiver.create(options)
                .receiveManual(queue)
                .doOnNext(RabbitMQReceiverMessage::settleWithAck)
                .as(StepVerifier::create)
                .expectNextMatches(it -> Arrays.equals(bodyText1.getBytes(StandardCharsets.UTF_8), it.body()))
                .thenCancel()
                .verify();

        RabbitMQReceiver.create(options)
                .receiveManual(queue)
                .doOnNext(RabbitMQReceiverMessage::settleWithAck)
                .as(StepVerifier::create)
                .expectNextMatches(it -> Arrays.equals(bodyText2.getBytes(StandardCharsets.UTF_8), it.body()))
                .thenCancel()
                .verify();

        assertEquals(0, RABBIT_MQ_TEST_SUPPORT.countMessages(queue));
    }

    @Test
    public void receiveManual_givenMessageSettledWithRequeue_expectsProcessingRepetition() throws IOException {
        String bodyText1 = "data1";

        RabbitMQSenderMessage<Object> message1 = RabbitMQSenderMessage.newBuilder()
                .exchange(exchange)
                .routingKey(routingKey)
                .body(bodyText1.getBytes(StandardCharsets.UTF_8))
                .build();

        sendMessages(message1);

        RabbitMQReceiverOptions options = RabbitMQReceiverOptions.newBuilder()
                .connectionProperties(AMQP_NODE.rabbitMQConnectionProperties())
                .build();

        RabbitMQReceiver.create(options)
                .receiveManual(queue)
                .doOnNext(RabbitMQReceiverMessage::settleWithRequeue)
                .as(StepVerifier::create)
                .expectNextMatches(it -> Arrays.equals(bodyText1.getBytes(StandardCharsets.UTF_8), it.body()))
                .thenCancel()
                .verify();

        RabbitMQReceiver.create(options)
                .receiveManual(queue)
                .doOnNext(RabbitMQReceiverMessage::settleWithRequeue)
                .as(StepVerifier::create)
                .expectNextMatches(RabbitMQReceiverMessage::redeliver)
                .thenCancel()
                .verify();

        assertEquals(1, RABBIT_MQ_TEST_SUPPORT.countMessages(queue));
    }

    @Test
    public void receiveManual_givenMessageSettledWithReject_expectsRetainment() throws IOException {
        String bodyText1 = "data1";

        RabbitMQSenderMessage<Object> message1 = RabbitMQSenderMessage.newBuilder()
                .exchange(exchange)
                .routingKey(routingKey)
                .body(bodyText1.getBytes(StandardCharsets.UTF_8))
                .build();

        sendMessages(message1);

        RabbitMQReceiverOptions options = RabbitMQReceiverOptions.newBuilder()
                .connectionProperties(AMQP_NODE.rabbitMQConnectionProperties())
                .build();

        RabbitMQReceiver.create(options)
                .receiveManual(queue)
                .doOnNext(RabbitMQReceiverMessage::settleWithReject)
                .as(StepVerifier::create)
                .expectNextMatches(it -> Arrays.equals(bodyText1.getBytes(StandardCharsets.UTF_8), it.body()))
                .thenCancel()
                .verify();

        // AMQP handles rejection the same as requeue. Would be better to be able to configure DLQ.
        assertEquals(1, RABBIT_MQ_TEST_SUPPORT.countMessages(queue));
    }

    @SafeVarargs
    private static void sendMessages(RabbitMQSenderMessage<Object>... messages) {
        RabbitMQSenderOptions options = RabbitMQSenderOptions.newBuilder()
                .connectionProperties(AMQP_NODE.rabbitMQConnectionProperties())
                .build();
        RabbitMQSender sender = RabbitMQSender.create(options);
        try {
            Flux.just(messages).as(sender::send).then().block();
        } finally {
            sender.close();
        }
    }
}
