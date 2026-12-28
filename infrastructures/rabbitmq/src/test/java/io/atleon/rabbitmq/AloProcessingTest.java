package io.atleon.rabbitmq;

import io.atleon.amqp.embedded.EmbeddedAmqpNode;
import io.atleon.core.Alo;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;

public class AloProcessingTest {

    @AutoClose("stop")
    private static final EmbeddedAmqpNode AMQP_NODE = EmbeddedAmqpNode.start();

    private static final RabbitMQTestSupport RABBIT_MQ_TEST_SUPPORT = new RabbitMQTestSupport(AMQP_NODE);

    private final String queue = RABBIT_MQ_TEST_SUPPORT.createRandomQueue();

    @Test
    public void acknowledgedDataIsNotRepublished() {
        AloRabbitMQSender.create(RABBIT_MQ_TEST_SUPPORT.configSource())
                .sendBodies(Mono.just("DATA"), DefaultRabbitMQMessageCreator.minimalBasicToDefaultExchange(queue))
                .then()
                .block();

        AloRabbitMQReceiver.create(RABBIT_MQ_TEST_SUPPORT.configSource())
                .receiveAloBodies(queue)
                .as(StepVerifier::create)
                .consumeNextWith(Alo::acknowledge)
                .thenCancel()
                .verify();

        AloRabbitMQReceiver.create(RABBIT_MQ_TEST_SUPPORT.configSource())
                .receiveAloBodies(queue)
                .as(StepVerifier::create)
                .expectSubscription()
                .expectNoEvent(Duration.ofSeconds(10L))
                .thenCancel()
                .verify();
    }

    @Test
    public void unacknowledgedDataIsRepublished() {
        AloRabbitMQSender.create(RABBIT_MQ_TEST_SUPPORT.configSource())
                .sendBodies(Mono.just("DATA"), DefaultRabbitMQMessageCreator.minimalBasicToDefaultExchange(queue))
                .then()
                .block();

        AloRabbitMQReceiver.create(RABBIT_MQ_TEST_SUPPORT.configSource())
                .receiveAloBodies(queue)
                .as(StepVerifier::create)
                .expectNextCount(1)
                .thenCancel()
                .verify();

        AloRabbitMQReceiver.create(RABBIT_MQ_TEST_SUPPORT.configSource())
                .receiveAloBodies(queue)
                .as(StepVerifier::create)
                .expectNextCount(1)
                .thenCancel()
                .verify();
    }

    @Test
    public void nacknowledgedDataIsRepublished() {
        AloRabbitMQSender.create(RABBIT_MQ_TEST_SUPPORT.configSource())
                .sendBodies(
                        Flux.just("DATA1", "DATA2", "DATA3"),
                        DefaultRabbitMQMessageCreator.minimalBasicToDefaultExchange(queue))
                .then()
                .block();

        AloRabbitMQReceiver.create(RABBIT_MQ_TEST_SUPPORT.configSource())
                .receiveAloBodies(queue)
                .resubscribeOnError(AloProcessingTest.class.getSimpleName(), Duration.ofSeconds(0L))
                .as(StepVerifier::create)
                .expectNextCount(1)
                .consumeNextWith(alo -> Alo.nacknowledge(alo, new RuntimeException()))
                .expectNextCount(2)
                .thenCancel()
                .verify();
    }
}
