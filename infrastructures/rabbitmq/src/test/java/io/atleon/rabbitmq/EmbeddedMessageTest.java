package io.atleon.rabbitmq;

import com.rabbitmq.client.Connection;
import io.atleon.amqp.embedded.EmbeddedAmqpNode;
import io.atleon.core.Alo;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

class EmbeddedMessageTest {

    @AutoClose("stop")
    private static final EmbeddedAmqpNode AMQP_NODE = EmbeddedAmqpNode.start();

    private static final RabbitMQConfigSource RABBIT_MQ_CONFIG_SOURCE =
            TestRabbitMQConfigSourceFactory.createStringSource(AMQP_NODE.rabbitMQConnectionProperties());

    private final String queue = EmbeddedMessageTest.class.getSimpleName() + UUID.randomUUID();

    @BeforeEach
    public void setup() throws Exception {
        try (Connection connection = RABBIT_MQ_CONFIG_SOURCE.createConnectionNow()) {
            connection.createChannel().queueDeclare(queue, false, false, false, null);
        }
    }

    @Test
    public void consumedMessagesMatchSent() {
        String body = UUID.randomUUID().toString();

        AloRabbitMQSender.<String>create(RABBIT_MQ_CONFIG_SOURCE)
                .sendBodies(Mono.just(body), DefaultRabbitMQMessageCreator.minimalBasicToDefaultExchange(queue))
                .then()
                .block();

        AloRabbitMQReceiver.<String>create(RABBIT_MQ_CONFIG_SOURCE)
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
