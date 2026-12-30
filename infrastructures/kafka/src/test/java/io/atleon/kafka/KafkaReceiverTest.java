package io.atleon.kafka;

import io.atleon.kafka.embedded.EmbeddedKafkaNode;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.LongSerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collector;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KafkaReceiverTest {

    @AutoClose("stop")
    private static final EmbeddedKafkaNode KAFKA_NODE = EmbeddedKafkaNode.start(it -> it.numPartitions(2));

    private static final KafkaTestSupport KAFKA_TEST_SUPPORT = new KafkaTestSupport(KAFKA_NODE);

    private final String topic = KAFKA_TEST_SUPPORT.createRandomTopic();

    @Test
    public void receiveAutoAck_givenSuccessfulProcessing_expectsProcessingContinuation() {
        KafkaSenderRecord<String, String, Object> senderRecord1 =
                KafkaSenderRecord.create(topic, "key", "value1", null);
        KafkaSenderRecord<String, String, Object> senderRecord2 =
                KafkaSenderRecord.create(topic, "key", "value2", null);

        sendStrings(senderRecord1, senderRecord2);

        ConsumerListener.Closure closureListener = ConsumerListener.closure();
        KafkaReceiverOptions<String, String> receiverOptions = newStringReceiverOptionsBuilder()
                .consumerListener(closureListener)
                .build();

        KafkaReceiver.create(receiverOptions)
                .receiveAutoAck(Collections.singletonList(topic))
                .take(1)
                .concatMap(Function.identity())
                .as(StepVerifier::create)
                .consumeNextWith(it -> assertEquals(senderRecord1.value(), it.value()))
                .expectComplete()
                .verify();

        assertNull(closureListener.closed().block());

        KafkaReceiver.create(receiverOptions)
                .receiveAutoAck(Collections.singletonList(topic))
                .concatMap(Function.identity())
                .as(StepVerifier::create)
                .consumeNextWith(it -> assertEquals(senderRecord2.value(), it.value()))
                .thenCancel()
                .verify();
    }

    @Test
    public void receiveAutoAck_givenFailedProcessing_expectsReprocessing() {
        KafkaSenderRecord<String, String, Object> senderRecord = KafkaSenderRecord.create(topic, "key", "value1", null);

        sendStrings(senderRecord);

        ConsumerListener.Closure closureListener = ConsumerListener.closure();
        KafkaReceiverOptions<String, String> receiverOptions = newStringReceiverOptionsBuilder()
                .consumerListener(closureListener)
                .build();

        Flux<?> flux = KafkaReceiver.create(receiverOptions)
                .receiveAutoAck(Collections.singletonList(topic))
                .doOnNext(it -> {
                    throw new UnsupportedOperationException("Boom");
                });

        assertThrows(UnsupportedOperationException.class, flux::blockLast);
        assertNull(closureListener.closed().block());

        KafkaReceiver.create(receiverOptions)
                .receiveAutoAck(Collections.singletonList(topic))
                .concatMap(Function.identity())
                .as(StepVerifier::create)
                .consumeNextWith(it -> assertEquals(senderRecord.value(), it.value()))
                .thenCancel()
                .verify();
    }

    @Test
    public void receiveAutoAck_givenCommitlessOffsets_expectsStatelessProcessing() {
        KafkaSenderRecord<String, String, Object> senderRecord1 =
                KafkaSenderRecord.create(topic, "key", "value1", null);

        sendStrings(senderRecord1);

        ConsumerListener.Closure closureListener = ConsumerListener.closure();
        KafkaReceiverOptions<String, String> receiverOptions = newStringReceiverOptionsBuilder()
                .consumerListener(closureListener)
                .commitlessOffsetTracking()
                .build();

        KafkaReceiver.create(receiverOptions)
                .receiveAutoAck(Collections.singletonList(topic))
                .concatMap(Function.identity())
                .as(StepVerifier::create)
                .consumeNextWith(it -> assertEquals(senderRecord1.value(), it.value()))
                .thenCancel()
                .verify();

        assertNull(closureListener.closed().block());

        KafkaReceiver.create(receiverOptions)
                .receiveAutoAck(Collections.singletonList(topic))
                .concatMap(Function.identity())
                .as(StepVerifier::create)
                .consumeNextWith(it -> assertEquals(senderRecord1.value(), it.value()))
                .thenCancel()
                .verify();
    }

    @Test
    public void receiveAutoAckWithoutBalance_givenSeekToTimestampOnce_expectsConsumptionStateKeeping() {
        long now = System.currentTimeMillis();

        KafkaSenderRecord<String, String, Object> senderRecord1 =
                KafkaSenderRecord.create(new ProducerRecord<>(topic, null, now, "key", "value1"), null);
        KafkaSenderRecord<String, String, Object> senderRecord2 =
                KafkaSenderRecord.create(new ProducerRecord<>(topic, null, now + 1, "key", "value2"), null);
        KafkaSenderRecord<String, String, Object> senderRecord3 =
                KafkaSenderRecord.create(new ProducerRecord<>(topic, null, now + 2, "key", "value3"), null);

        sendStrings(senderRecord1, senderRecord2, senderRecord3);

        ConsumerListener.Closure closureListener = ConsumerListener.closure();
        KafkaReceiverOptions<String, String> receiverOptions = newStringReceiverOptionsBuilder()
                .consumerListener(closureListener)
                .build();

        KafkaReceiver.create(receiverOptions)
                .receiveAutoAckWithoutBalance(Collections.singletonList(topic))
                .take(2)
                .concatMap(Function.identity())
                .as(StepVerifier::create)
                .consumeNextWith(it -> assertEquals(senderRecord1.value(), it.value()))
                .consumeNextWith(it -> assertEquals(senderRecord2.value(), it.value()))
                .expectComplete()
                .verify(Duration.ofSeconds(10));

        assertNull(closureListener.closed().block(Duration.ofSeconds(10)));

        ConsumerListener seekListener = ConsumerListener.seekToTimestampOnce(now + 1);
        ConsumerListener.Closure seekingClosureListener = ConsumerListener.closure();
        KafkaReceiverOptions<String, String> seekingReceiverOptions = receiverOptions.toBuilder()
                .consumerListener(new ConsumerListener() {
                    @Override
                    public void onPartitionsAssigned(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
                        seekListener.onPartitionsAssigned(consumer, partitions);
                    }

                    @Override
                    public void close() {
                        seekingClosureListener.close();
                    }
                })
                .build();

        KafkaReceiver.create(seekingReceiverOptions)
                .receiveAutoAckWithoutBalance(Collections.singletonList(topic))
                .take(1)
                .concatMap(Function.identity())
                .as(StepVerifier::create)
                .consumeNextWith(it -> assertEquals(senderRecord2.value(), it.value()))
                .expectComplete()
                .verify(Duration.ofSeconds(10));

        assertNull(seekingClosureListener.closed().block(Duration.ofSeconds(10)));

        // Reusing the seek-once listener must resume from the committed offset on this subscription.
        KafkaReceiver.create(seekingReceiverOptions)
                .receiveAutoAckWithoutBalance(Collections.singletonList(topic))
                .take(1)
                .concatMap(Function.identity())
                .as(StepVerifier::create)
                .consumeNextWith(it -> assertEquals(senderRecord3.value(), it.value()))
                .expectComplete()
                .verify(Duration.ofSeconds(10));
    }

    @Test
    public void receiveManual_givenUnacknowledgedRecord_expectsReprocessing() {
        KafkaSenderRecord<String, String, Object> senderRecord = KafkaSenderRecord.create(topic, "key", "value", null);

        sendStrings(senderRecord);

        ConsumerListener.Closure closureListener = ConsumerListener.closure();
        KafkaReceiverOptions<String, String> receiverOptions = newStringReceiverOptionsBuilder()
                .consumerListener(closureListener)
                .build();

        KafkaReceiver.create(receiverOptions)
                .receiveManual(Collections.singletonList(topic))
                .as(StepVerifier::create)
                .expectNextMatches(it -> it.consumerRecord().key().equals(senderRecord.key()))
                .thenCancel()
                .verify();

        assertNull(closureListener.closed().block());

        KafkaReceiver.create(receiverOptions)
                .receiveManual(Collections.singletonList(topic))
                .as(StepVerifier::create)
                .expectNextMatches(it -> it.consumerRecord().key().equals(senderRecord.key()))
                .thenCancel()
                .verify();
    }

    @Test
    public void receiveManual_givenAcknowledgedRecord_expectsProcessingContinuation() {
        KafkaSenderRecord<String, String, Object> senderRecord1 =
                KafkaSenderRecord.create(topic, "key", "value1", null);
        KafkaSenderRecord<String, String, Object> senderRecord2 =
                KafkaSenderRecord.create(topic, "key", "value2", null);

        sendStrings(senderRecord1, senderRecord2);

        ConsumerListener.Closure closureListener = ConsumerListener.closure();
        KafkaReceiverOptions<String, String> receiverOptions = newStringReceiverOptionsBuilder()
                .consumerListener(closureListener)
                .build();

        KafkaReceiver.create(receiverOptions)
                .receiveManual(Collections.singletonList(topic))
                .doOnNext(KafkaReceiverRecord::acknowledge)
                .as(StepVerifier::create)
                .expectNextMatches(it -> it.consumerRecord().key().equals(senderRecord1.key()))
                .thenCancel()
                .verify();

        assertNull(closureListener.closed().block());

        KafkaReceiver.create(receiverOptions)
                .receiveManual(Collections.singletonList(topic))
                .as(StepVerifier::create)
                .expectNextMatches(it -> it.consumerRecord().key().equals(senderRecord2.key()))
                .thenCancel()
                .verify();
    }

    @Test
    public void receiveManual_givenNegativelyAcknowledgedRecord_expectsErrorAndReprocessing() {
        KafkaSenderRecord<String, String, Object> senderRecord1 =
                KafkaSenderRecord.create(topic, "key", "value1", null);
        KafkaSenderRecord<String, String, Object> senderRecord2 =
                KafkaSenderRecord.create(topic, "key", "value2", null);

        sendStrings(senderRecord1, senderRecord2);

        ConsumerListener.Closure closureListener = ConsumerListener.closure();
        KafkaReceiverOptions<String, String> receiverOptions = newStringReceiverOptionsBuilder()
                .consumerListener(closureListener)
                .build();

        KafkaReceiver.create(receiverOptions)
                .receiveManual(Collections.singletonList(topic))
                .as(StepVerifier::create)
                .consumeNextWith(KafkaReceiverRecord::acknowledge)
                .consumeNextWith(it -> it.nacknowledge(new UnsupportedOperationException("Boom")))
                .expectError(UnsupportedOperationException.class)
                .verify();

        assertNull(closureListener.closed().block());

        KafkaReceiver.create(receiverOptions)
                .receiveManual(Collections.singletonList(topic))
                .as(StepVerifier::create)
                .expectNextMatches(it -> it.consumerRecord().key().equals(senderRecord2.key()))
                .thenCancel()
                .verify();
    }

    @Test
    public void receiveManual_givenOutOfOrderAcknowledgements_expectsCorrectProcessingContinuation() {
        KafkaSenderRecord<String, String, Object> senderRecord1 =
                KafkaSenderRecord.create(topic, "key", "value1", null);
        KafkaSenderRecord<String, String, Object> senderRecord2 =
                KafkaSenderRecord.create(topic, "key", "value2", null);
        KafkaSenderRecord<String, String, Object> senderRecord3 =
                KafkaSenderRecord.create(topic, "key", "value3", null);

        sendStrings(senderRecord1, senderRecord2, senderRecord3);

        ConsumerListener.Closure closureListener = ConsumerListener.closure();
        KafkaReceiverOptions<String, String> receiverOptions = newStringReceiverOptionsBuilder()
                .consumerListener(closureListener)
                .build();

        KafkaReceiver.create(receiverOptions)
                .receiveManual(Collections.singletonList(topic))
                .as(StepVerifier::create)
                .consumeNextWith(KafkaReceiverRecord::acknowledge)
                .expectNextMatches(it -> it.consumerRecord().key().equals(senderRecord2.key()))
                .consumeNextWith(KafkaReceiverRecord::acknowledge)
                .thenCancel()
                .verify();

        assertNull(closureListener.closed().block());

        KafkaReceiver.create(receiverOptions)
                .receiveManual(Collections.singletonList(topic))
                .as(StepVerifier::create)
                .expectNextMatches(it -> it.consumerRecord().key().equals(senderRecord2.key()))
                .thenCancel()
                .verify();
    }

    @Test
    public void receiveManual_givenTooManyUnacknowledgedRecords_expectsPausedEmission() {
        sendStrings(
                KafkaSenderRecord.create(topic, "key", "value1", null),
                KafkaSenderRecord.create(topic, "key", "value2", null));

        KafkaReceiverOptions<String, String> receiverOptions =
                newStringReceiverOptionsBuilder().maxActiveInFlight(1).build();

        AtomicReference<KafkaReceiverRecord<String, String>> firstRecord = new AtomicReference<>();
        KafkaReceiver.create(receiverOptions)
                .receiveManual(Collections.singletonList(topic))
                .as(StepVerifier::create)
                .consumeNextWith(firstRecord::set)
                .expectNoEvent(receiverOptions.pollTimeout().multipliedBy(2))
                .then(() -> firstRecord.get().acknowledge())
                .expectNextMatches(it -> it.value().equals("value2"))
                .thenCancel()
                .verify();
    }

    @Test
    public void receiveManual_givenCommitTriggering_expectsCommittedOffsets() {
        String groupId = UUID.randomUUID().toString();

        sendStrings(
                KafkaSenderRecord.create(topic, "key", "value1", null),
                KafkaSenderRecord.create(topic, "key", "value2", null));

        KafkaReceiverOptions<String, String> receiverOptions = KafkaReceiverOptions.<String, String>newBuilder()
                .consumerProperties(newStringConsumerProperties(groupId))
                .commitBatchSize(2)
                .build();

        KafkaReceiver.create(receiverOptions)
                .receiveManual(Collections.singletonList(topic))
                .as(StepVerifier::create)
                .consumeNextWith(KafkaReceiverRecord::acknowledge)
                .consumeNextWith(KafkaReceiverRecord::acknowledge)
                .thenAwait(Duration.ofSeconds(1L))
                .then(() -> {
                    try (ReactiveAdmin admin = ReactiveAdmin.create(newKafkaProperties())) {
                        Long maxOffset = admin.listTopicPartitionGroupOffsets(groupId)
                                .reduce(0L, (max, next) -> Math.max(max, next.groupOffset()))
                                .block();
                        assertEquals(2, maxOffset);
                    }
                })
                .thenCancel()
                .verify();
    }

    @Test
    public void receiveManual_givenAcknowledgementWithinTerminationGracePeriod_expectsCommitment() {
        String groupId = UUID.randomUUID().toString();

        sendStrings(KafkaSenderRecord.create(topic, "key", "value1", null));

        ConsumerListener.Closure closureListener = ConsumerListener.closure();
        KafkaReceiverOptions<String, String> receiverOptions = KafkaReceiverOptions.<String, String>newBuilder()
                .consumerListener(closureListener)
                .consumerProperties(newStringConsumerProperties(groupId))
                .terminationGracePeriod(Duration.ofSeconds(1L))
                .build();

        Duration ackDelay = receiverOptions.terminationGracePeriod().dividedBy(2);
        KafkaReceiver.create(receiverOptions)
                .receiveManual(Collections.singletonList(topic))
                .as(StepVerifier::create)
                .consumeNextWith(it -> Mono.fromRunnable(it::acknowledge)
                        .delaySubscription(ackDelay)
                        .subscribe())
                .thenCancel()
                .verify();

        assertNull(closureListener.closed().block());

        try (ReactiveAdmin admin = ReactiveAdmin.create(newKafkaProperties())) {
            Long maxOffset = admin.listTopicPartitionGroupOffsets(groupId)
                    .reduce(0L, (max, next) -> Math.max(max, next.groupOffset()))
                    .block();
            assertEquals(1, maxOffset);
        }
    }

    @Test
    public void receiveManual_givenAcknowledgedRecordAheadOfCommit_expectsHonoredProcessingOnResubscription() {
        String groupId = UUID.randomUUID().toString();

        // All records share the same key so that they are produced to (and consumed from) the same
        // partition, where ahead-of-commit honorship applies.
        KafkaSenderRecord<String, String, Object> senderRecord1 =
                KafkaSenderRecord.create(topic, "key", "value1", null);
        KafkaSenderRecord<String, String, Object> senderRecord2 =
                KafkaSenderRecord.create(topic, "key", "value2", null);
        KafkaSenderRecord<String, String, Object> senderRecord3 =
                KafkaSenderRecord.create(topic, "key", "value3", null);
        KafkaSenderRecord<String, String, Object> senderRecord4 =
                KafkaSenderRecord.create(topic, "key", "value4", null);
        KafkaSenderRecord<String, String, Object> senderRecord5 =
                KafkaSenderRecord.create(topic, "key", "value5", null);

        sendStrings(senderRecord1, senderRecord2, senderRecord3, senderRecord4, senderRecord5);

        ConsumerListener.Closure closureListener = ConsumerListener.closure();
        KafkaReceiverOptions<String, String> receiverOptions = KafkaReceiverOptions.<String, String>newBuilder()
                .consumerListener(closureListener)
                .consumerProperties(newStringConsumerProperties(groupId))
                .acknowledgedAheadOfCommitOffsetTracking()
                .build();

        // Receive all five records, then acknowledge the first and the fourth. Strict acknowledgement
        // ordering advances the committed offset only past the first record, while the fourth record's
        // completed processing is recorded ahead of the committed offset as commit metadata.
        List<KafkaReceiverRecord<String, String>> receivedRecords = new ArrayList<>();
        KafkaReceiver.create(receiverOptions)
                .receiveManual(Collections.singletonList(topic))
                .as(StepVerifier::create)
                .consumeNextWith(receivedRecords::add)
                .consumeNextWith(receivedRecords::add)
                .consumeNextWith(receivedRecords::add)
                .consumeNextWith(receivedRecords::add)
                .consumeNextWith(receivedRecords::add)
                .then(() -> {
                    receivedRecords.get(0).acknowledge();
                    receivedRecords.get(3).acknowledge();
                })
                .thenCancel()
                .verify();

        assertEquals(
                Arrays.asList("value1", "value2", "value3", "value4", "value5"),
                receivedRecords.stream().map(KafkaReceiverRecord::value).collect(Collectors.toList()));
        assertNull(closureListener.closed().block());

        // On resubscription, consumption resumes from the committed offset (past the first record),
        // and the honored fourth record is not re-emitted, leaving the second, third, and fifth.
        KafkaReceiver.create(receiverOptions)
                .receiveManual(Collections.singletonList(topic))
                .as(StepVerifier::create)
                .consumeNextWith(it -> assertEquals(senderRecord2.value(), it.value()))
                .consumeNextWith(it -> assertEquals(senderRecord3.value(), it.value()))
                .consumeNextWith(it -> assertEquals(senderRecord5.value(), it.value()))
                .thenCancel()
                .verify();
    }

    @Test
    public void receiveManual_givenAcknowledgedRecordAheadOfNoCommit_expectsHonoredProcessingOnResubscription() {
        String groupId = UUID.randomUUID().toString();

        // All records share the same key so that they are produced to (and consumed from) the same
        // partition, where ahead-of-commit honorship applies.
        KafkaSenderRecord<String, String, Object> senderRecord1 =
                KafkaSenderRecord.create(topic, "key", "value1", null);
        KafkaSenderRecord<String, String, Object> senderRecord2 =
                KafkaSenderRecord.create(topic, "key", "value2", null);
        KafkaSenderRecord<String, String, Object> senderRecord3 =
                KafkaSenderRecord.create(topic, "key", "value3", null);

        sendStrings(senderRecord1, senderRecord2, senderRecord3);

        ConsumerListener.Closure closureListener = ConsumerListener.closure();
        KafkaReceiverOptions<String, String> receiverOptions = KafkaReceiverOptions.<String, String>newBuilder()
                .consumerListener(closureListener)
                .consumerProperties(newStringConsumerProperties(groupId))
                .acknowledgedAheadOfCommitOffsetTracking()
                .build();

        // Receive all three records, then acknowledge the second. Since the first is not
        // acknowledged the committed offset will not advance, but we should still end up honoring
        // uncommitted progress.
        List<KafkaReceiverRecord<String, String>> receivedRecords = new ArrayList<>();
        KafkaReceiver.create(receiverOptions)
                .receiveManual(Collections.singletonList(topic))
                .as(StepVerifier::create)
                .consumeNextWith(receivedRecords::add)
                .consumeNextWith(receivedRecords::add)
                .consumeNextWith(receivedRecords::add)
                .then(() -> receivedRecords.get(1).acknowledge())
                .thenCancel()
                .verify();

        assertEquals(
                Arrays.asList("value1", "value2", "value3"),
                receivedRecords.stream().map(KafkaReceiverRecord::value).collect(Collectors.toList()));
        assertNull(closureListener.closed().block());

        // On resubscription, consumption resumes from the initializing offset ("earliest")
        // and the honored second record is not re-emitted, leaving the first and third.
        KafkaReceiver.create(receiverOptions)
                .receiveManual(Collections.singletonList(topic))
                .as(StepVerifier::create)
                .consumeNextWith(it -> assertEquals(senderRecord1.value(), it.value()))
                .consumeNextWith(it -> assertEquals(senderRecord3.value(), it.value()))
                .thenCancel()
                .verify();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void receiveTxManual_givenCommitmentBatchTriggering_expectsTransactionExecution(boolean commitlessOffsets) {
        String groupId = UUID.randomUUID().toString();
        int partition = 0;

        sendStrings(
                KafkaSenderRecord.create(topic, partition, "key", "value1", null),
                KafkaSenderRecord.create(topic, partition, "key", "value2", null));

        KafkaReceiverOptions.Builder<String, String> optionsBuilder = KafkaReceiverOptions.<String, String>newBuilder()
                .consumerProperties(newStringConsumerProperties(groupId))
                .commitBatchSize(2);
        KafkaReceiverOptions<String, String> receiverOptions = commitlessOffsets
                ? optionsBuilder.commitlessOffsetTracking().build()
                : optionsBuilder.simpleOffsetTracking().build();

        KafkaTxManager txManager = mock(KafkaTxManager.class);
        when(txManager.begin()).thenReturn(Mono.empty());
        when(txManager.sendOffsets(any(), any())).thenReturn(Mono.empty());
        when(txManager.commit()).thenReturn(Mono.empty());

        KafkaReceiver.create(receiverOptions)
                .receiveTxManual(Mono.just(txManager), Collections.singletonList(topic))
                .as(StepVerifier::create)
                .consumeNextWith(KafkaReceiverRecord::acknowledge)
                .consumeNextWith(KafkaReceiverRecord::acknowledge)
                .thenAwait(Duration.ofSeconds(1L))
                .thenCancel()
                .verify();

        verify(txManager, times(1)).begin();
        verify(txManager, commitlessOffsets ? never() : times(1))
                .sendOffsets(
                        argThat(it ->
                                it.get(new TopicPartition(topic, partition)).offset() == 2),
                        argThat(it -> it.groupId().equals(groupId)));
        verify(txManager, times(1)).commit();
        verify(txManager, never()).abort();
    }

    @Test
    public void receiveTxManual_givenCommitmentPeriodTriggering_expectsTransactionExecution() {
        String groupId = UUID.randomUUID().toString();
        int partition = 0;

        sendStrings(
                KafkaSenderRecord.create(topic, partition, "key", "value1", null),
                KafkaSenderRecord.create(topic, partition, "key", "value2", null));

        KafkaReceiverOptions<String, String> receiverOptions = KafkaReceiverOptions.<String, String>newBuilder()
                .consumerProperties(newStringConsumerProperties(groupId))
                .commitPeriod(Duration.ofMillis(100))
                .build();

        KafkaTxManager txManager = mock(KafkaTxManager.class);
        when(txManager.begin()).thenReturn(Mono.empty());
        when(txManager.sendOffsets(any(), any())).thenReturn(Mono.empty());
        when(txManager.commit()).thenReturn(Mono.empty());

        KafkaReceiver.create(receiverOptions)
                .receiveTxManual(Mono.just(txManager), Collections.singletonList(topic))
                .as(it -> StepVerifier.create(it, 0))
                .thenRequest(1)
                .consumeNextWith(KafkaReceiverRecord::acknowledge)
                .thenAwait(receiverOptions.commitPeriod().multipliedBy(2))
                .thenRequest(1)
                .consumeNextWith(KafkaReceiverRecord::acknowledge)
                .thenAwait(receiverOptions.commitPeriod().multipliedBy(5))
                .thenCancel()
                .verify();

        verify(txManager, times(2)).begin();
        verify(txManager, times(1))
                .sendOffsets(
                        argThat(it ->
                                it.get(new TopicPartition(topic, partition)).offset() == 1),
                        argThat(it -> it.groupId().equals(groupId)));
        verify(txManager, times(1))
                .sendOffsets(
                        argThat(it ->
                                it.get(new TopicPartition(topic, partition)).offset() == 2),
                        argThat(it -> it.groupId().equals(groupId)));
        verify(txManager, times(2)).commit();
        verify(txManager, never()).abort();
    }

    @Test
    public void receiveTxManual_givenAbortionTriggering_expectsTransactionExecution() {
        String groupId = UUID.randomUUID().toString();
        int partition = 0;

        sendStrings(KafkaSenderRecord.create(topic, partition, "key", "value", null));

        KafkaReceiverOptions<String, String> receiverOptions = KafkaReceiverOptions.<String, String>newBuilder()
                .consumerProperties(newStringConsumerProperties(groupId))
                .commitBatchSize(2)
                .build();

        KafkaTxManager txManager = mock(KafkaTxManager.class);
        when(txManager.begin()).thenReturn(Mono.empty());
        when(txManager.abort()).thenReturn(Mono.empty());

        KafkaReceiver.create(receiverOptions)
                .receiveTxManual(Mono.just(txManager), Collections.singletonList(topic))
                .as(StepVerifier::create)
                .consumeNextWith(it -> it.nacknowledge(new UnsupportedOperationException("Boom")))
                .expectError(UnsupportedOperationException.class)
                .verify();

        verify(txManager, times(1)).begin();
        verify(txManager, timeout(1000).times(1)).abort();
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1000})
    public void receiveManualInRanges_givenEarliestToLatestRange_expectsConsumptionOfAllData(int count) {
        Set<Long> producedValues = sendLongs(
                createRandomLongValues(count, Collectors.toSet()),
                value -> KafkaSenderRecord.create(topic, value, value, value));

        OffsetRange offsetRange = OffsetCriteria.earliest().to(OffsetCriteria.latest());
        Set<Long> result = receiveLongValues(topic, offsetRange, Collectors.toSet());

        assertEquals(producedValues, result);
    }

    @Test
    public void receiveManualInRanges_givenUsageOfArbitraryConsumerGroupCriteria_expectsException() {
        String randomConsumerGroup = UUID.randomUUID().toString();

        var randomConsumerGroupCriteria = OffsetCriteria.consumerGroup(randomConsumerGroup, null);
        var noneOffsetResetCriteria = OffsetCriteria.consumerGroup(null, OffsetResetStrategy.NONE);
        var nonArbitraryResetCriteria = OffsetCriteria.consumerGroup("test", OffsetResetStrategy.LATEST);

        assertThrows(
                IllegalArgumentException.class,
                () -> receiveLongValues(topic, randomConsumerGroupCriteria.asRange(), Collectors.toSet()));
        assertThrows(
                IllegalArgumentException.class,
                () -> receiveLongValues(topic, noneOffsetResetCriteria.asRange(), Collectors.toSet()));
        assertTrue(receiveLongValues(topic, nonArbitraryResetCriteria.asRange(), Collectors.toSet())
                .isEmpty());
    }

    @Test
    public void receiveManualInRanges_givenNoSelectedPartitions_expectsEmptyCompletion() {
        sendLongs(List.of(1L), value -> KafkaSenderRecord.create(topic, 0, value, value, value));

        ConsumerListener.Closure closureListener = ConsumerListener.closure();
        KafkaReceiverOptions<Long, Long> receiverOptions = newLongReceiverOptionsBuilder()
                .consumerListener(closureListener)
                .commitlessOffsetTracking()
                .build();
        OffsetRangeProvider offsetRangeProvider = __ -> Optional.empty();

        KafkaReceiver.create(receiverOptions)
                .receiveManualInRanges(Collections.singletonList(topic), offsetRangeProvider)
                .as(StepVerifier::create)
                .expectComplete()
                .verify(Duration.ofSeconds(10));

        assertNull(closureListener.closed().block(Duration.ofSeconds(10)));
    }

    @Test
    public void receiveManualInRanges_givenRepeatedSubscription_expectsConsumptionOfAllDataOnEachSubscription() {
        List<Long> producedValues = sendLongs(
                LongStream.range(0, 4).boxed().collect(Collectors.toList()),
                value -> KafkaSenderRecord.create(topic, 0, value, value, value));

        KafkaReceiverOptions<Long, Long> receiverOptions =
                newLongReceiverOptionsBuilder().commitlessOffsetTracking().build();
        OffsetRangeProvider offsetRangeProvider = OffsetRangeProvider.earliestToLatestFromAllTopicPartitions();
        Flux<Long> receivedValues = KafkaReceiver.create(receiverOptions)
                .receiveManualInRanges(Collections.singletonList(topic), offsetRangeProvider)
                .doOnNext(KafkaReceiverRecord::acknowledge)
                .map(KafkaReceiverRecord::value);

        receivedValues
                .collectList()
                .repeat(1)
                .as(StepVerifier::create)
                .expectNext(producedValues, producedValues)
                .expectComplete()
                .verify(Duration.ofSeconds(10));
    }

    @Test
    public void receiveManualInRanges_givenSingletonEarliestCriteria_expectsConsumptionOfEarliestRecord() {
        List<Long> producedValues = sendLongs(
                createRandomLongValues(4, Collectors.toList()),
                value -> KafkaSenderRecord.create(topic, 0, value, value, value));

        List<Long> result = receiveLongValues(topic, OffsetCriteria.earliest().asRange());

        assertEquals(producedValues.subList(0, 1), result);
    }

    @Test
    public void receiveManualInRanges_givenSingletonLatestCriteria_expectsConsumptionOfLatestRecord() {
        List<Long> producedValues = sendLongs(
                createRandomLongValues(4, Collectors.toList()),
                value -> KafkaSenderRecord.create(topic, 0, value, value, value));

        List<Long> result = receiveLongValues(topic, OffsetCriteria.latest().asRange());

        assertEquals(producedValues.subList(producedValues.size() - 1, producedValues.size()), result);
    }

    @Test
    public void receiveManualInRanges_givenSingletonRawOffsetCriteria_expectsConsumptionOfRecordAtOffset() {
        List<Long> producedValues = sendLongs(
                createRandomLongValues(4, Collectors.toList()),
                value -> KafkaSenderRecord.create(topic, 0, value, value, value));

        List<Long> result = receiveLongValues(topic, OffsetCriteria.raw(1).asRange());

        assertEquals(producedValues.subList(1, 2), result);
    }

    @Test
    public void receiveManualInRanges_givenRawOffsetRanges_expectsConsumptionOfRecordsInOffsetRange() {
        List<Long> producedValues = sendLongs(
                createRandomLongValues(4, Collectors.toList()),
                value -> KafkaSenderRecord.create(topic, 0, value, value, value));

        assertEquals(
                producedValues.subList(0, 2),
                receiveLongValues(topic, OffsetCriteria.raw(0).to(OffsetCriteria.raw(1))));
        assertEquals(
                producedValues.subList(1, 3),
                receiveLongValues(topic, OffsetCriteria.raw(1).to(OffsetCriteria.raw(2))));
        assertEquals(
                producedValues.subList(2, 4),
                receiveLongValues(topic, OffsetCriteria.raw(2).to(OffsetCriteria.raw(3))));
        assertEquals(
                producedValues.subList(3, 4),
                receiveLongValues(topic, OffsetCriteria.raw(3).to(OffsetCriteria.raw(4))));
    }

    @Test
    public void receiveManualInRanges_givenSingletonTimestampCriteria_expectsConsumptionOfRecordAtTimestamp() {
        long now = System.currentTimeMillis();
        List<Long> producedTimestamps = sendLongs(
                IntStream.range(0, 3).mapToObj(index -> now + (index * 2L)).collect(Collectors.toList()),
                epoch -> KafkaSenderRecord.create(new ProducerRecord<>(topic, 0, epoch, epoch, epoch), null));

        List<Long> result = receiveLongValues(
                topic, OffsetCriteria.timestamp(producedTimestamps.get(1)).asRange());

        assertEquals(producedTimestamps.subList(1, 2), result);
    }

    @Test
    public void receiveManualInRanges_givenTimestampRanges_expectsConsumptionOfRecordsInTimestampRange() {
        long now = System.currentTimeMillis();
        List<Long> producedTimestamps = sendLongs(
                IntStream.range(0, 3).mapToObj(index -> now + (index * 2L)).collect(Collectors.toList()),
                epoch -> KafkaSenderRecord.create(new ProducerRecord<>(topic, 0, epoch, epoch, epoch), null));

        assertEquals(
                Collections.emptyList(),
                receiveLongValues(topic, timestampRange(producedTimestamps.get(0) - 2, producedTimestamps.get(0) - 1)));
        assertEquals(
                producedTimestamps.subList(0, 1),
                receiveLongValues(topic, timestampRange(producedTimestamps.get(0) - 1, producedTimestamps.get(0))));
        assertEquals(
                producedTimestamps.subList(0, 1),
                receiveLongValues(topic, timestampRange(producedTimestamps.get(0) - 1, producedTimestamps.get(0) + 1)));
        assertEquals(
                producedTimestamps.subList(0, 1),
                receiveLongValues(topic, timestampRange(producedTimestamps.get(0), producedTimestamps.get(0) + 1)));
        assertEquals(
                producedTimestamps.subList(0, 2),
                receiveLongValues(topic, timestampRange(producedTimestamps.get(0), producedTimestamps.get(1))));
        assertEquals(
                producedTimestamps.subList(1, 2),
                receiveLongValues(topic, timestampRange(producedTimestamps.get(1) - 1, producedTimestamps.get(1) + 1)));
        assertEquals(
                producedTimestamps.subList(1, 3),
                receiveLongValues(topic, timestampRange(producedTimestamps.get(1), producedTimestamps.get(2))));
        assertEquals(
                producedTimestamps.subList(2, 3),
                receiveLongValues(topic, timestampRange(producedTimestamps.get(2) - 1, producedTimestamps.get(2))));
        assertEquals(
                producedTimestamps.subList(2, 3),
                receiveLongValues(topic, timestampRange(producedTimestamps.get(2) - 1, producedTimestamps.get(2) + 1)));
        assertEquals(
                producedTimestamps.subList(2, 3),
                receiveLongValues(topic, timestampRange(producedTimestamps.get(2), producedTimestamps.get(2) + 1)));
        assertEquals(
                Collections.emptyList(),
                receiveLongValues(topic, timestampRange(producedTimestamps.get(2) + 1, producedTimestamps.get(2) + 2)));
        assertEquals(
                producedTimestamps,
                receiveLongValues(topic, timestampRange(producedTimestamps.get(0), producedTimestamps.get(2))));
    }

    @Test
    public void receiveManualInRanges_givenConsecutiveConsumerGroupEarliestToLatestRanges_expectsResumption() {
        String groupId = UUID.randomUUID().toString();
        Set<Long> firstValues = sendLongs(
                createRandomLongValues(10, Collectors.toSet()),
                value -> KafkaSenderRecord.create(topic, value, value, value));

        KafkaReceiverOptions<Long, Long> receiverOptions = newLongReceiverOptionsBuilder()
                .consumerProperty(ConsumerConfig.GROUP_ID_CONFIG, groupId)
                .consumerProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
                .build();
        OffsetRange offsetRange = OffsetCriteria.consumerGroup().to(OffsetCriteria.latest());
        OffsetRangeProvider offsetRangeProvider = OffsetRangeProvider.inOffsetRangeFromAllTopicPartitions(offsetRange);

        Set<Long> firstResult = receiveLongValues(receiverOptions, topic, offsetRangeProvider, Collectors.toSet());

        Set<Long> secondValues = sendLongs(
                createRandomLongValues(5, Collectors.toSet()),
                value -> KafkaSenderRecord.create(topic, value, value, value));

        Set<Long> secondResult = receiveLongValues(receiverOptions, topic, offsetRangeProvider, Collectors.toSet());

        assertEquals(firstValues, firstResult);
        assertEquals(secondValues, secondResult);
    }

    @Test
    public void receiveManualInRanges_givenRangesOverASinglePartition_expectsConsumptionOfRecordsInRangeOnPartition() {
        List<Long> producedValues = sendLongs(
                LongStream.range(0, 6).boxed().collect(Collectors.toList()),
                value -> KafkaSenderRecord.create(topic, (int) (value / 3), value, value, value));

        OffsetRange earliestToLatest = OffsetCriteria.earliest().to(OffsetCriteria.latest());
        OffsetRangeProvider allValuesFromFirstPartition = OffsetRangeProvider.newBuilder()
                .inOffsetRangeFromTopicPartition(new TopicPartition(topic, 0), earliestToLatest)
                .build();
        OffsetRangeProvider partialValuesFromSecondPartition = OffsetRangeProvider.newBuilder()
                .inOffsetRangeFromTopicPartition(new TopicPartition(topic, 1), 1, OffsetCriteria.latest())
                .build();

        assertEquals(producedValues.subList(0, 3), receiveLongValues(topic, allValuesFromFirstPartition));
        assertEquals(producedValues.subList(4, 6), receiveLongValues(topic, partialValuesFromSecondPartition));
    }

    @Test
    public void receiveManualInRanges_givenStartingOffsetRangeProvider_expectsResumptionOfConsumption() {
        List<Long> producedValues = sendLongs(
                LongStream.range(0, 6).boxed().collect(Collectors.toList()),
                value -> KafkaSenderRecord.create(topic, (int) (value / 3), value, value, value));

        OffsetRangeProvider startingInFirstPartition = OffsetRangeProvider.startingFromRawOffsetInTopicPartition(
                new TopicPartition(topic, 0), 2, OffsetCriteria.earliest().to(OffsetCriteria.latest()));

        assertEquals(producedValues.subList(2, 6), receiveLongValues(topic, startingInFirstPartition));
    }

    @Test
    public void receiveManualInRanges_givenRawOffsetsInSinglePartition_expectsConsumptionOfRecordsInRawOffsetRange() {
        List<Long> producedValues = sendLongs(
                LongStream.range(0, 6).boxed().collect(Collectors.toList()),
                value -> KafkaSenderRecord.create(topic, (int) (value / 3), value, value, value));

        OffsetRangeProvider recordsInFirstPartition =
                OffsetRangeProvider.usingRawOffsetRange(new TopicPartition(topic, 0), RawOffsetRange.of(1, 2));

        assertEquals(producedValues.subList(1, 3), receiveLongValues(topic, recordsInFirstPartition));
    }

    @Test
    public void receiveManualInRanges_givenLackOfAcknowledgementWithinGracePeriod_expectsTimeoutException() {
        List<Long> producedValues = sendLongs(
                LongStream.range(0, 1).boxed().collect(Collectors.toList()),
                value -> KafkaSenderRecord.create(topic, (int) (value / 3), value, value, value));

        KafkaReceiverOptions<Long, Long> receiverOptions = newLongReceiverOptionsBuilder()
                .revocationGracePeriod(Duration.ofMillis(100))
                .build();

        OffsetRangeProvider rangeProvider = OffsetRangeProvider.earliestToLatestFromAllTopicPartitions();
        KafkaReceiver.create(receiverOptions)
                .receiveManualInRanges(Collections.singletonList(topic), rangeProvider)
                .map(KafkaReceiverRecord::value)
                .buffer(1)
                .as(StepVerifier::create)
                .expectNext(producedValues)
                .expectError(TimeoutException.class)
                .verify();
    }

    @SafeVarargs
    private static <T> void sendStrings(KafkaSenderRecord<String, String, T>... senderRecords) {
        KafkaSenderOptions<String, String> senderOptions = KafkaSenderOptions.<String, String>newBuilder()
                .producerProperties(newKafkaProperties())
                .producerProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName())
                .producerProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName())
                .build();

        sendRecords(senderOptions, Flux.just(senderRecords));
    }

    private static <C extends Collection<Long>> C sendLongs(
            C values, Function<Long, KafkaSenderRecord<Long, Long, Long>> recordCreator) {
        KafkaSenderOptions<Long, Long> senderOptions = KafkaSenderOptions.<Long, Long>newBuilder()
                .producerProperties(newKafkaProperties())
                .producerProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, LongSerializer.class.getName())
                .producerProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, LongSerializer.class.getName())
                .build();

        sendRecords(senderOptions, Flux.fromIterable(values).map(recordCreator));

        return values;
    }

    private static <K, V, T> List<KafkaSenderResult<T>> sendRecords(
            KafkaSenderOptions<K, V> senderOptions, Flux<KafkaSenderRecord<K, V, T>> senderRecords) {
        KafkaSender<K, V> sender = KafkaSender.create(senderOptions);
        try {
            return senderRecords.as(sender::send).collectList().block();
        } finally {
            sender.close();
        }
    }

    private static List<Long> receiveLongValues(String topic, OffsetRange offsetRange) {
        return receiveLongValues(topic, offsetRange, Collectors.toList());
    }

    private static <C extends Collection<Long>> C receiveLongValues(
            String topic, OffsetRange offsetRange, Collector<Long, ?, C> collector) {
        OffsetRangeProvider rangeProvider = OffsetRangeProvider.newBuilder()
                .inOffsetRangeFromAllTopicPartitions(offsetRange)
                .maxConcurrentTopicPartitions(Integer.MAX_VALUE)
                .build();
        return receiveLongValues(topic, rangeProvider, collector);
    }

    private static List<Long> receiveLongValues(String topic, OffsetRangeProvider offsetRangeProvider) {
        return receiveLongValues(topic, offsetRangeProvider, Collectors.toList());
    }

    private static <C extends Collection<Long>> C receiveLongValues(
            String topic, OffsetRangeProvider offsetRangeProvider, Collector<Long, ?, C> collector) {
        KafkaReceiverOptions<Long, Long> receiverOptions =
                newLongReceiverOptionsBuilder().commitlessOffsetTracking().build();
        return receiveLongValues(receiverOptions, topic, offsetRangeProvider, collector);
    }

    private static <C extends Collection<Long>> C receiveLongValues(
            KafkaReceiverOptions<Long, Long> receiverOptions,
            String topic,
            OffsetRangeProvider offsetRangeProvider,
            Collector<Long, ?, C> collector) {
        return KafkaReceiver.create(receiverOptions)
                .receiveManualInRanges(Collections.singletonList(topic), offsetRangeProvider)
                .doOnNext(KafkaReceiverRecord::acknowledge)
                .map(KafkaReceiverRecord::value)
                .collect(collector)
                .block();
    }

    private static KafkaReceiverOptions.Builder<String, String> newStringReceiverOptionsBuilder() {
        return KafkaReceiverOptions.<String, String>newBuilder()
                .consumerProperties(
                        newStringConsumerProperties(UUID.randomUUID().toString()));
    }

    private static Map<String, Object> newStringConsumerProperties(String groupId) {
        Map<String, Object> consumerProperties = newConsumerProperties(groupId);
        consumerProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        return consumerProperties;
    }

    private static KafkaReceiverOptions.Builder<Long, Long> newLongReceiverOptionsBuilder() {
        return KafkaReceiverOptions.<Long, Long>newBuilder()
                .consumerProperties(newKafkaProperties())
                .consumerProperty(ConsumerConfig.GROUP_ID_CONFIG, "test")
                .consumerProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, LongDeserializer.class.getName())
                .consumerProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, LongDeserializer.class.getName());
    }

    private static Map<String, Object> newConsumerProperties(String groupId) {
        Map<String, Object> consumerProperties = newKafkaProperties();
        consumerProperties.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        consumerProperties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return consumerProperties;
    }

    private static Map<String, Object> newKafkaProperties() {
        Map<String, Object> properties = new HashMap<>();
        properties.put(CommonClientConfigs.CLIENT_ID_CONFIG, UUID.randomUUID().toString());
        properties.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, KAFKA_NODE.bootstrapServersConnect());
        return properties;
    }

    private static <T> T createRandomLongValues(int count, Collector<Long, ?, T> collector) {
        Random random = new Random();
        return IntStream.range(0, count).mapToObj(unused -> random.nextLong()).collect(collector);
    }

    private static OffsetRange timestampRange(long minEpochMillis, long maxEpochMillis) {
        return OffsetCriteria.timestamp(minEpochMillis).to(OffsetCriteria.timestamp(maxEpochMillis));
    }
}
