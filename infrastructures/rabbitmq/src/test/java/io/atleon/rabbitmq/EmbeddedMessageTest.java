package io.atleon.rabbitmq;

import io.atleon.amqp.embedded.EmbeddedAmqpNode;
import io.atleon.core.Alo;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

class EmbeddedMessageTest {

    @AutoClose("stop")
    private static final EmbeddedAmqpNode AMQP_NODE = EmbeddedAmqpNode.start();

    private static final RabbitMQTestSupport RABBIT_MQ_TEST_SUPPORT = new RabbitMQTestSupport(AMQP_NODE);

    private final String queue = RABBIT_MQ_TEST_SUPPORT.createRandomQueue();

    @AutoClose
    private final AloRabbitMQSender<String> sender = AloRabbitMQSender.create(RABBIT_MQ_TEST_SUPPORT.configSource());

    @Test
    public void consumedMessagesMatchSent() {
        String body = UUID.randomUUID().toString();

        sender.sendBodies(Mono.just(body), DefaultRabbitMQMessageCreator.minimalBasicToDefaultExchange(queue))
                .then()
                .block();

        AloRabbitMQReceiver.<String>create(RABBIT_MQ_TEST_SUPPORT.configSource())
                .receiveAloBodies(queue)
                .as(StepVerifier::create)
                .consumeNextWith(aloString -> {
                    assertEquals(body, aloString.get());
                    Alo.acknowledge(aloString);
                })
                .thenCancel()
                .verify();
    }
}
