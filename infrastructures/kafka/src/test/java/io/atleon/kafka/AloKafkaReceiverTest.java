package io.atleon.kafka;

import io.atleon.core.Alo;
import io.atleon.core.AloFlux;
import io.atleon.kafka.embedded.EmbeddedKafkaNode;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.NoOffsetForPartitionException;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.LongSerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collector;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AloKafkaReceiverTest {

    @AutoClose("stop")
    private static final EmbeddedKafkaNode KAFKA_NODE = EmbeddedKafkaNode.start(it -> it.numPartitions(2));

    private static final KafkaTestSupport KAFKA_TEST_SUPPORT = new KafkaTestSupport(KAFKA_NODE);

    private final String topic = KAFKA_TEST_SUPPORT.createRandomTopic();

    @AutoClose
    private final AloKafkaSender<String, String> sender = AloKafkaSender.create(KAFKA_TEST_SUPPORT.configSource());

    @Test
    void receiveAloRecords_givenMultipleSubscriptionAttempts_expectsEnforcementOfMutualExclusion() {
        AloFlux<ConsumerRecord<Object, Object>> aloFlux = AloKafkaReceiver.create(KAFKA_TEST_SUPPORT.configSource())
                .receiveAloRecords(Collections.singletonList(topic));

        StepVerifier.create(aloFlux)
                .expectSubscription()
                .thenAwait(Duration.ofSeconds(1))
                .then(() ->
                        aloFlux.unwrap().timeout(Duration.ZERO, Flux.empty()).blockFirst())
                .expectError(IllegalStateException.class)
                .verify(Duration.ofSeconds(30));
    }

    @Test
    public void receiveAloRecordsUpTo_givenEarliestToLatestReception_expectsSnapshot() {
        String groupId = "group-" + UUID.randomUUID();

        List<Long> producedValues = produceRecordsFromValues(
                newProducerConfigs(LongSerializer.class, LongSerializer.class),
                createRandomLongValues(1, Collectors.toList()),
                value -> new ProducerRecord<>(topic, 0, value, value));

        List<Long> result = receiveValuesAsLongsUpTo(topic, groupId, "earliest", OffsetCriteria.latest());

        assertEquals(producedValues, result);
    }

    @Test
    public void receiveAloRecordsUpTo_givenLatestReceptionAndGroupHasNotBeenUsed_expectsNoReception() {
        String groupId = "group-" + UUID.randomUUID();

        produceRecordsFromValues(
                newProducerConfigs(LongSerializer.class, LongSerializer.class),
                createRandomLongValues(4, Collectors.toList()),
                value -> new ProducerRecord<>(topic, 0, value, value));

        assertThrows(
                NoOffsetForPartitionException.class,
                () -> receiveValuesAsLongsUpTo(topic, groupId, "none", OffsetCriteria.latest()));
        assertTrue(receiveValuesAsLongsUpTo(topic, groupId, "latest", OffsetCriteria.latest())
                .isEmpty());
    }

    @Test
    public void receiveAloRecordsUpTo_givenEarliestToLatestAfterGroupHasBeenUsed_expectsNoRepeatedReception() {
        String groupId = "group-" + UUID.randomUUID();

        List<Long> producedValues = produceRecordsFromValues(
                newProducerConfigs(LongSerializer.class, LongSerializer.class),
                createRandomLongValues(4, Collectors.toList()),
                value -> new ProducerRecord<>(topic, 0, value, value));

        List<Long> firstResult = receiveValuesAsLongsUpTo(topic, groupId, "earliest", OffsetCriteria.latest());
        List<Long> secondResult = receiveValuesAsLongsUpTo(topic, groupId, "earliest", OffsetCriteria.latest());

        assertEquals(producedValues, firstResult);
        assertTrue(secondResult.isEmpty());
    }

    @Test
    public void receiveAloRecordsUpTo_givenEarliestToLatestAfterNoCommittedPriorUsage_expectsSnapshot() {
        String groupId = "group-" + UUID.randomUUID();

        List<Long> producedValues = produceRecordsFromValues(
                newProducerConfigs(LongSerializer.class, LongSerializer.class),
                createRandomLongValues(1, Collectors.toList()),
                value -> new ProducerRecord<>(topic, 1, value, value));

        List<Long> result = receiveValuesAsLongsUpTo(topic, groupId, "earliest", OffsetCriteria.latest());

        assertEquals(producedValues, result);
    }

    @Test
    void receivePrioritizedAloRecords_givenBackupOfLowPriorityRecords_expectsReceptionOfHighPriorityRecords() {
        Flux.range(0, 10_000)
                .map(it -> new ProducerRecord<>(topic, 1, it.toString(), it.toString()))
                .transform(sender::sendRecords)
                .then()
                .block();

        ProducerRecord<String, String> priorityRecord = new ProducerRecord<>(topic, 0, "DATA", "DATA");

        AloKafkaReceiver.create(KAFKA_TEST_SUPPORT.configSource())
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

    private List<Long> receiveValuesAsLongsUpTo(
            String topic, String groupId, String offsetResetStrategy, OffsetCriteria maxInclusive) {
        return newConsumerConfigSource(groupId, ByteArrayDeserializer.class, LongDeserializer.class)
                .with(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, offsetResetStrategy)
                .as(AloKafkaReceiver::<Object, Long>create)
                .receiveAloRecordsUpTo(topic, maxInclusive)
                .consumeAloAndGet(Alo::acknowledge)
                .map(ConsumerRecord::value)
                .collectList()
                .block();
    }

    private static KafkaConfigSource newProducerConfigs(
            Class<? extends Serializer<?>> keySerializer, Class<? extends Serializer<?>> valueSerializer) {
        return newBaseConfigSource()
                .with(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, keySerializer.getName())
                .with(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, valueSerializer.getName());
    }

    private static KafkaConfigSource newConsumerConfigSource(
            String groupId,
            Class<? extends Deserializer<?>> keyDeserializer,
            Class<? extends Deserializer<?>> valueDeserializer) {
        return newBaseConfigSource()
                .with(ConsumerConfig.GROUP_ID_CONFIG, groupId)
                .with(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, keyDeserializer.getName())
                .with(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, valueDeserializer.getName());
    }

    private static KafkaConfigSource newBaseConfigSource() {
        return KafkaConfigSource.useClientIdAsName()
                .withClientId(AloKafkaReceiverTest.class.getSimpleName())
                .withBootstrapServers(KAFKA_NODE.bootstrapServersConnect());
    }

    private static <T, C extends Collection<T>> C produceRecordsFromValues(
            KafkaConfigSource configSource, C data, Function<T, ProducerRecord<Object, T>> recordCreator) {
        try (AloKafkaSender<Object, T> sender = AloKafkaSender.create(configSource)) {
            Flux.fromIterable(data)
                    .map(recordCreator)
                    .transform(sender::sendRecords)
                    .then()
                    .block(Duration.ofSeconds(30));
        }
        return data;
    }

    private static <T> T createRandomLongValues(int count, Collector<Long, ?, T> collector) {
        Random random = new Random();
        return IntStream.range(0, count).mapToObj(unused -> random.nextLong()).collect(collector);
    }
}
