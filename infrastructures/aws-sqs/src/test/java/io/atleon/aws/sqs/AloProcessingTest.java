package io.atleon.aws.sqs;

import io.atleon.aws.testcontainers.AtleonLocalStackContainer;
import io.atleon.core.Alo;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;

public class AloProcessingTest {

    @AutoClose
    private static final AtleonLocalStackContainer CONTAINER = AtleonLocalStackContainer.createAndStart();

    private static final SqsTestSupport SQS_TEST_SUPPORT = new SqsTestSupport(CONTAINER);

    private final String queueUrl = SQS_TEST_SUPPORT.createRandomQueue();

    @AutoClose
    private final AloSqsSender<String> sender = AloSqsSender.create(SQS_TEST_SUPPORT.configSource());

    @Test
    public void receiveAloBodies_givenAcknowledgedData_expectsNoRedelivery() {
        sender.sendBodies(Mono.just("DATA"), ComposedSqsMessage::fromBody, queueUrl)
                .then()
                .block();

        AloSqsReceiver.create(SQS_TEST_SUPPORT.configSource())
                .receiveAloBodies(queueUrl)
                .as(StepVerifier::create)
                .consumeNextWith(Alo::acknowledge)
                .thenCancel()
                .verify();

        AloSqsReceiver.create(SQS_TEST_SUPPORT.configSource())
                .receiveAloBodies(queueUrl)
                .as(StepVerifier::create)
                .expectSubscription()
                .expectNoEvent(Duration.ofSeconds(10L))
                .thenCancel()
                .verify();
    }

    @Test
    public void receiveAloBodies_givenUnacknowledgedData_expectsRedelivery() {
        sender.sendBodies(Mono.just("DATA"), ComposedSqsMessage::fromBody, queueUrl)
                .then()
                .block();

        AloSqsReceiver.create(SQS_TEST_SUPPORT.configSource())
                .receiveAloBodies(queueUrl)
                .as(StepVerifier::create)
                .expectNextCount(1)
                .thenCancel()
                .verify();

        AloSqsReceiver.create(SQS_TEST_SUPPORT.configSource())
                .receiveAloBodies(queueUrl)
                .as(StepVerifier::create)
                .expectNextCount(1)
                .thenCancel()
                .verify();
    }

    @Test
    public void receiveAloBodies_givenNacknowledgedData_expectsRedelivery() {
        sender.sendBodies(Flux.just("DATA1", "DATA2", "DATA3"), ComposedSqsMessage::fromBody, queueUrl)
                .then()
                .block();

        AloSqsReceiver.create(SQS_TEST_SUPPORT.configSource())
                .receiveAloBodies(queueUrl)
                .resubscribeOnError(AloProcessingTest.class.getSimpleName(), Duration.ofSeconds(0L))
                .as(StepVerifier::create)
                .expectNextCount(1)
                .consumeNextWith(alo -> Alo.nacknowledge(alo, new RuntimeException()))
                .expectNextCount(2)
                .thenCancel()
                .verify();
    }
}
