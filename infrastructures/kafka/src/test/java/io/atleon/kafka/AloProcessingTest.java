package io.atleon.kafka;

import io.atleon.core.Alo;
import io.atleon.kafka.embedded.EmbeddedKafkaNode;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.Collections;
import java.util.function.Function;

public class AloProcessingTest {

    @AutoClose("stop")
    private static final EmbeddedKafkaNode KAFKA_NODE = EmbeddedKafkaNode.start(it -> it.numPartitions(3));

    private static final KafkaTestSupport KAFKA_TEST_SUPPORT = new KafkaTestSupport(KAFKA_NODE);

    private final String topic = KAFKA_TEST_SUPPORT.createRandomTopic();

    @AutoClose
    private final AloKafkaSender<String, String> sender = AloKafkaSender.create(KAFKA_TEST_SUPPORT.configSource());

    @Test
    void receiveAloValues_givenAcknowledgedData_expectsNoRedelivery() {
        sender.sendValues(Mono.just("DATA"), topic, Function.identity()).then().block();
        KafkaConfigSource configSource = KAFKA_TEST_SUPPORT.configSource();

        AloKafkaReceiver.create(configSource)
                .receiveAloValues(Collections.singletonList(topic))
                .as(StepVerifier::create)
                .consumeNextWith(Alo::acknowledge)
                .thenCancel()
                .verify();

        AloKafkaReceiver.create(configSource)
                .receiveAloValues(Collections.singletonList(topic))
                .as(StepVerifier::create)
                .expectSubscription()
                .expectNoEvent(Duration.ofSeconds(10L))
                .thenCancel()
                .verify();
    }

    @Test
    void receiveAloValues_givenUnacknowledgedData_expectsRedelivery() {
        sender.sendValues(Mono.just("DATA"), topic, Function.identity()).then().block();
        KafkaConfigSource configSource = KAFKA_TEST_SUPPORT.configSource();

        AloKafkaReceiver.create(configSource)
                .receiveAloValues(Collections.singletonList(topic))
                .as(StepVerifier::create)
                .expectNextCount(1)
                .thenCancel()
                .verify();

        AloKafkaReceiver.create(configSource)
                .receiveAloValues(Collections.singletonList(topic))
                .as(StepVerifier::create)
                .expectNextCount(1)
                .thenCancel()
                .verify();
    }

    @Test
    void receiveAloValues_givenNacknowledgedData_expectsRedelivery() {
        Flux.just("DATA1", "DATA2", "DATA3")
                .index((index, data) -> new ProducerRecord<>(topic, Math.toIntExact(index), data, data))
                .transform(sender::sendRecords)
                .then()
                .block();

        AloKafkaReceiver.create(KAFKA_TEST_SUPPORT.configSource())
                .receiveAloValues(Collections.singletonList(topic))
                .resubscribeOnError(AloProcessingTest.class.getSimpleName(), Duration.ofSeconds(0L))
                .as(StepVerifier::create)
                .expectNextCount(1)
                .consumeNextWith(alo -> Alo.nacknowledge(alo, new RuntimeException()))
                .expectNextCount(2)
                .thenCancel()
                .verify();
    }
}
