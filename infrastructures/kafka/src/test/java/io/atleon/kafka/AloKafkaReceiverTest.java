package io.atleon.kafka;

import io.atleon.core.Alo;
import io.atleon.core.AloFlux;
import io.atleon.kafka.embedded.EmbeddedKafkaNode;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;

class AloKafkaReceiverTest {

    @AutoClose("stop")
    private static final EmbeddedKafkaNode KAFKA_NODE = EmbeddedKafkaNode.start(it -> it.numPartitions(2));

    private static final KafkaConfigSource KAFKA_CONFIG_SOURCE =
            TestKafkaConfigSourceFactory.createSource(KAFKA_NODE.bootstrapServersConnect());

    private final String topic = KAFKA_NODE.createRandomTopicNow(AloKafkaReceiverTest.class.getSimpleName());

    @AutoClose
    private final AloKafkaSender<Object, Object> sender = AloKafkaSender.create(KAFKA_CONFIG_SOURCE);

    @Test
    void receiveAloRecords_givenMultipleSubscriptionAttempts_expectsEnforcementOfMutualExclusion() {
        AloFlux<ConsumerRecord<Object, Object>> aloFlux =
                AloKafkaReceiver.create(KAFKA_CONFIG_SOURCE).receiveAloRecords(Collections.singletonList(topic));

        StepVerifier.create(aloFlux)
                .expectSubscription()
                .thenAwait(Duration.ofSeconds(1))
                .then(() ->
                        aloFlux.unwrap().timeout(Duration.ZERO, Flux.empty()).blockFirst())
                .expectError(IllegalStateException.class)
                .verify(Duration.ofSeconds(30));
    }

    @Test
    void receivePrioritizedAloRecords_givenBackupOfLowPriorityRecords_expectsReceptionOfHighPriorityRecords() {
        Flux.range(0, 10_000)
                .map(it -> new ProducerRecord<Object, Object>(topic, 1, it.toString(), it.toString()))
                .transform(sender::sendRecords)
                .then()
                .block();

        ProducerRecord<Object, Object> priorityRecord = new ProducerRecord<>(topic, 0, "DATA", "DATA");

        AloKafkaReceiver.create(KAFKA_CONFIG_SOURCE)
                .receivePrioritizedAloRecords(topic, TopicPartition::partition)
                .map(ConsumerRecord::value)
                .consumeAloAndGet(Alo::acknowledge)
                .as(StepVerifier::create)
                .expectNextCount(1_000)
                .then(() -> sender.sendRecord(priorityRecord).block())
                .recordWith(ArrayList::new)
                .expectNextCount(5_000)
                .expectRecordedMatches(it -> it.contains(priorityRecord.value()))
                .thenCancel()
                .verify(Duration.ofSeconds(30));
    }
}
