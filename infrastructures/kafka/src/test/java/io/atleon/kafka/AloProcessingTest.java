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

    private static final KafkaConfigSource KAFKA_CONFIG_SOURCE =
            TestKafkaConfigSourceFactory.createSource(KAFKA_NODE.bootstrapServersConnect());

    private final String topic = KAFKA_NODE.createRandomTopicNow(AloProcessingTest.class.getSimpleName());

    @AutoClose
    private final AloKafkaSender<String, String> sender = AloKafkaSender.create(KAFKA_CONFIG_SOURCE);

    @Test
    void receiveAloValues_givenAcknowledgedData_expectsNoRedelivery() {
        sender.sendValues(Mono.just("DATA"), topic, Function.identity()).then().block();

        AloKafkaReceiver.create(KAFKA_CONFIG_SOURCE)
                .receiveAloValues(Collections.singletonList(topic))
                .as(StepVerifier::create)
                .consumeNextWith(Alo::acknowledge)
                .thenCancel()
                .verify();

        AloKafkaReceiver.create(KAFKA_CONFIG_SOURCE)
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

        AloKafkaReceiver.create(KAFKA_CONFIG_SOURCE)
                .receiveAloValues(Collections.singletonList(topic))
                .as(StepVerifier::create)
                .expectNextCount(1)
                .thenCancel()
                .verify();

        AloKafkaReceiver.create(KAFKA_CONFIG_SOURCE)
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

        AloKafkaReceiver.create(KAFKA_CONFIG_SOURCE)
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
