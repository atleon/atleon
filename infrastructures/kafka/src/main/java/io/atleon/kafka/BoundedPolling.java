package io.atleon.kafka;

import io.atleon.core.SerialQueue;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.common.TopicPartition;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Scheduler;

import java.time.Duration;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

/**
 * Realizes the constraints of bounded polling by attaching to the available extension points for
 * partition assignment, polling invocation, and reception lifecycle.
 */
final class BoundedPolling implements ConsumptionSpec, ReceptionListener, PollStrategy {

    private final Collection<String> topics;

    private final OffsetRangeProvider offsetRangeProvider;

    private final java.util.function.Consumer<OffsetCriteria> offsetCriteriaValidator;

    private final Sinks.Many<Integer> polledRecordCounts;

    private final SerialQueue<Long> deactivatedRecordCountQueue;

    private final Flux<Long> deactivatedRecordTotals;

    private final Sinks.Empty<Void> closed = Sinks.unsafe().empty();

    private final Map<TopicPartition, Long> maxExclusiveOffsets = new LinkedHashMap<>();

    private final Set<TopicPartition> permittedPartitions = new HashSet<>();

    public BoundedPolling(
            Collection<String> topics,
            OffsetRangeProvider offsetRangeProvider,
            java.util.function.Consumer<OffsetCriteria> offsetCriteriaValidator) {
        this.topics = topics;
        this.offsetRangeProvider = offsetRangeProvider;
        this.offsetCriteriaValidator = offsetCriteriaValidator;
        this.polledRecordCounts = Sinks.unsafe().many().unicast().onBackpressureError();
        var deactivatedRecordCountSink = Sinks.unsafe().many().unicast().<Long>onBackpressureError();
        this.deactivatedRecordCountQueue = SerialQueue.onEmitNext(deactivatedRecordCountSink);
        this.deactivatedRecordTotals = deactivatedRecordCountSink
                .asFlux()
                .scan(0L, Long::sum)
                .replay(1)
                .autoConnect(0);
    }

    @Override
    public void onInit(Consumer<?, ?> consumer, ConsumerRebalanceListener rebalanceListener) {
        SortedMap<TopicPartition, OffsetRange> offsetRanges = topics.stream()
                .flatMap(it -> consumer.partitionsFor(it).stream())
                .map(it -> new TopicPartition(it.topic(), it.partition()))
                .flatMap(tp -> offsetRangeProvider.forTopicPartition(tp).map(it -> Map.entry(tp, it)).stream())
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue, (l, r) -> r, this::newPartitionMap));

        // Assign all possible partitions now, such that position lookup(s) may work
        consumer.assign(offsetRanges.keySet());

        Map<TopicPartition, OffsetCriteria> minOffsetCriteria = offsetRanges.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, it -> it.getValue().minInclusive()));
        Map<TopicPartition, OffsetCriteria> maxOffsetCriteria = offsetRanges.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, it -> it.getValue().maxInclusive()));

        Map<TopicPartition, Long> minOffsets = calculateOffsets(consumer, minOffsetCriteria, Extrema.MIN);
        Map<TopicPartition, Long> maxOffsets = calculateOffsets(consumer, maxOffsetCriteria, Extrema.MAX);
        Map<TopicPartition, Long> beginningOffsets = consumer.beginningOffsets(minOffsets.keySet());
        Map<TopicPartition, Long> endOffsets = consumer.endOffsets(maxOffsets.keySet());

        for (TopicPartition partition : offsetRanges.keySet()) {
            Long minOffset = minOffsets.get(partition);
            Long maxOffset = maxOffsets.get(partition);
            if (minOffset == null || maxOffset == null) {
                continue;
            }

            long clampedMinOffset = Math.max(minOffset, beginningOffsets.get(partition));
            long clampedMaxOffset = Math.min(maxOffset, endOffsets.get(partition));
            if (clampedMaxOffset - clampedMinOffset > 0) {
                consumer.seek(partition, clampedMinOffset);
                maxExclusiveOffsets.put(partition, clampedMaxOffset);
            }
        }

        // Reassign (retained) partitions and signal assignment
        consumer.assign(maxExclusiveOffsets.keySet());
        rebalanceListener.onPartitionsAssigned(maxExclusiveOffsets.keySet());

        // Handle possibility that there are no records to poll
        maybeCompletePolledRecordCounts();
    }

    @Override
    public void onClose(Consumer<?, ?> consumer, ConsumerRebalanceListener rebalanceListener) {
        try {
            rebalanceListener.onPartitionsRevoked(consumer.assignment());
        } catch (Throwable error) {
            closed.tryEmitError(error);
        }
    }

    @Override
    public void onRecordsDeactivated(TopicPartition partition, long count) {
        deactivatedRecordCountQueue.addAndDrain(count);
    }

    @Override
    public void close() {
        closed.tryEmitEmpty();
    }

    @Override
    public void onPollingPermitted(Collection<TopicPartition> partitions) {
        permittedPartitions.addAll(partitions);
    }

    @Override
    public void onPollingProhibited(Collection<TopicPartition> partitions) {
        permittedPartitions.removeAll(partitions);
    }

    @Override
    public void prepareForPoll(PollSelectionContext context) {
        Set<TopicPartition> partitions = maxExclusiveOffsets.keySet().stream()
                .filter(permittedPartitions::contains)
                .limit(offsetRangeProvider.maxConcurrentTopicPartitions())
                .collect(Collectors.toSet());
        context.selectExclusively(partitions);
    }

    @Override
    public <K, V> ConsumerRecords<K, V> onPoll(ConsumerRecords<K, V> consumerRecords) {
        Map<TopicPartition, List<ConsumerRecord<K, V>>> records = new LinkedHashMap<>();
        for (TopicPartition partition : consumerRecords.partitions()) {
            long maxExclusiveOffset = maxExclusiveOffsets.get(partition);
            // Should be no harm in potentially adding empty list of records due to truncation
            records.put(partition, maybeTruncate(consumerRecords.records(partition), maxExclusiveOffset));
        }

        Map<TopicPartition, OffsetAndMetadata> nextOffsets = extractNextOffsets(consumerRecords);
        for (Map.Entry<TopicPartition, OffsetAndMetadata> nextOffsetEntry : nextOffsets.entrySet()) {
            long maxExclusiveOffset = maxExclusiveOffsets.get(nextOffsetEntry.getKey());
            OffsetAndMetadata limitedNextOffset = maybeLimit(nextOffsetEntry.getValue(), maxExclusiveOffset);
            if (nextOffsetEntry.getValue() != limitedNextOffset) {
                nextOffsetEntry.setValue(limitedNextOffset);
                maxExclusiveOffsets.remove(nextOffsetEntry.getKey());
            }
        }

        int recordCount = records.values().stream().mapToInt(List::size).sum();
        if (recordCount != 0) {
            polledRecordCounts.emitNext(recordCount, Sinks.EmitFailureHandler.FAIL_FAST);
        }

        maybeCompletePolledRecordCounts();

        return new ConsumerRecords<>(records, nextOffsets);
    }

    public Mono<Long> pollingAndProcessingCompleted(Duration processingGracePeriod, Scheduler timer) {
        return polledRecordCounts
                .asFlux()
                .reduce(0L, Long::sum)
                .delayUntil(pollTotal -> awaitProcessingCompletion(pollTotal, processingGracePeriod, timer));
    }

    public <T> Mono<T> closed() {
        return closed.asMono().then(Mono.empty());
    }

    private <V> SortedMap<TopicPartition, V> newPartitionMap() {
        return new TreeMap<>(offsetRangeProvider.topicPartitionComparator());
    }

    private void maybeCompletePolledRecordCounts() {
        if (maxExclusiveOffsets.isEmpty()) {
            polledRecordCounts.emitComplete(Sinks.EmitFailureHandler.FAIL_FAST);
        }
    }

    private Mono<Void> awaitProcessingCompletion(Long pollTotal, Duration timeout, Scheduler timer) {
        String timeoutMessage = "Processing timed out. You must acknowledge received records within timeout=" + timeout;
        return deactivatedRecordTotals
                .takeUntil(pollTotal::equals)
                .then()
                .timeout(timeout, timer)
                .onErrorMap(TimeoutException.class, __ -> new TimeoutException(timeoutMessage));
    }

    private Map<TopicPartition, Long> calculateOffsets(
            Consumer<?, ?> consumer, Map<TopicPartition, OffsetCriteria> criteria, Extrema extrema) {
        Map<Class<? extends OffsetCriteria>, Map<TopicPartition, OffsetCriteria>> typedCriteria =
                criteria.entrySet().stream()
                        .peek(it -> offsetCriteriaValidator.accept(it.getValue()))
                        .collect(Collectors.groupingBy(
                                it -> it.getValue().getClass(),
                                Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue)));

        // Provide raw offsets and initialize result
        Map<TopicPartition, Long> providedOffsets =
                typedCriteria.getOrDefault(OffsetCriteria.Raw.class, Map.of()).entrySet().stream()
                        .collect(Collectors.toMap(Map.Entry::getKey, it -> toRawOffset(it.getValue(), extrema)));
        Map<TopicPartition, Long> result = new LinkedHashMap<>(providedOffsets);

        // Provide earliest offsets
        Set<TopicPartition> providedEarliest = typedCriteria
                .getOrDefault(OffsetCriteria.Earliest.class, Map.of())
                .keySet();
        Map<TopicPartition, Long> beginningOffsets =
                providedEarliest.isEmpty() ? Map.of() : consumer.beginningOffsets(providedEarliest);
        beginningOffsets.forEach((key, value) -> result.put(key, value + (extrema == Extrema.MAX ? 1 : 0)));

        // Provided latest offsets
        Set<TopicPartition> providedLatest = typedCriteria
                .getOrDefault(OffsetCriteria.Latest.class, Map.of())
                .keySet();
        Map<TopicPartition, Long> endOffsets =
                providedLatest.isEmpty() ? Map.of() : consumer.endOffsets(providedLatest);
        endOffsets.forEach((key, value) -> result.put(key, value - (extrema == Extrema.MIN ? 1 : 0)));

        // Provide timestamp offsets
        Map<TopicPartition, Long> providedOffsetTimestamps =
                typedCriteria.getOrDefault(OffsetCriteria.Timestamp.class, Map.of()).entrySet().stream()
                        .collect(Collectors.toMap(Map.Entry::getKey, it -> toOffsetTimestamp(it.getValue(), extrema)));
        Map<TopicPartition, OffsetAndTimestamp> timestampOffsets =
                providedOffsetTimestamps.isEmpty() ? Map.of() : consumer.offsetsForTimes(providedOffsetTimestamps);
        timestampOffsets.forEach((key, value) -> result.put(key, value != null ? value.offset() : Long.MAX_VALUE));

        // Provide consumer group offsets
        Set<TopicPartition> providedConsumerGroups = typedCriteria
                .getOrDefault(OffsetCriteria.ConsumerGroup.class, Map.of())
                .keySet();
        providedConsumerGroups.forEach(it -> result.put(it, consumer.position(it)));

        return result;
    }

    private static long toRawOffset(OffsetCriteria endpoint, Extrema extrema) {
        return OffsetCriteria.Raw.class.cast(endpoint).offset() + (extrema == Extrema.MAX ? 1 : 0);
    }

    private static long toOffsetTimestamp(OffsetCriteria offsetCriteria, Extrema extrema) {
        OffsetCriteria.Timestamp timestampEndpoint = OffsetCriteria.Timestamp.class.cast(offsetCriteria);
        return timestampEndpoint.value() + (extrema == Extrema.MAX ? 1 : 0);
    }

    private static <K, V> List<ConsumerRecord<K, V>> maybeTruncate(List<ConsumerRecord<K, V>> records, long toOffset) {
        int lastIndex = records.size() - 1;
        for (int index = lastIndex; index >= 0; index--) {
            if (records.get(index).offset() < toOffset) {
                return index == lastIndex ? records : records.subList(0, index + 1);
            }
        }
        return List.of();
    }

    private static OffsetAndMetadata maybeLimit(OffsetAndMetadata nextOffset, long toOffset) {
        return nextOffset.offset() >= toOffset
                ? new OffsetAndMetadata(toOffset, nextOffset.leaderEpoch(), nextOffset.metadata())
                : nextOffset;
    }

    /**
     * Handles case(s) where interceptors or custom consumers may return "tainted" poll batches.
     */
    private static Map<TopicPartition, OffsetAndMetadata> extractNextOffsets(ConsumerRecords<?, ?> consumerRecords) {
        Map<TopicPartition, OffsetAndMetadata> result = new LinkedHashMap<>(consumerRecords.nextOffsets());
        for (TopicPartition partition : consumerRecords.partitions()) {
            List<? extends ConsumerRecord<?, ?>> records = consumerRecords.records(partition);
            if (result.get(partition) == null && !records.isEmpty()) {
                ConsumerRecord<?, ?> lastRecord = records.get(records.size() - 1);
                result.put(partition, new OffsetAndMetadata(lastRecord.offset() + 1, lastRecord.leaderEpoch(), ""));
            }
        }
        return result;
    }

    private enum Extrema {
        MIN,
        MAX
    }
}
