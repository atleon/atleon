package io.atleon.kafka;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.common.TopicPartition;

import java.util.Collection;
import java.util.function.Function;
import java.util.regex.Pattern;

/**
 * Interface used to specify what topic(s) or partition(s) to request for consumption, with
 * callbacks for handling the lifecycle of assignment(s).
 */
interface ConsumptionSpec {

    static ConsumptionSpec subscribe(Collection<String> topics) {
        return (consumer, rebalanceListener) -> consumer.subscribe(topics, rebalanceListener);
    }

    static ConsumptionSpec subscribe(Pattern topicsPattern) {
        return (consumer, rebalanceListener) -> consumer.subscribe(topicsPattern, rebalanceListener);
    }

    static ConsumptionSpec assignAll(Collection<String> topics) {
        return new Assign(consumer -> topics.stream()
                .flatMap(topic -> consumer.partitionsFor(topic).stream())
                .map(partitionInfo -> new TopicPartition(partitionInfo.topic(), partitionInfo.partition()))
                .toList());
    }

    static ConsumptionSpec assignFixed(Collection<TopicPartition> topicPartitions) {
        return new Assign(__ -> topicPartitions);
    }

    void onInit(Consumer<?, ?> consumer, ConsumerRebalanceListener rebalanceListener);

    // Only necessary for partition-specific consumption
    default void onClose(Consumer<?, ?> consumer, ConsumerRebalanceListener rebalanceListener) {}

    final class Assign implements ConsumptionSpec {

        private final Function<Consumer<?, ?>, Collection<TopicPartition>> topicPartitionsExtractor;

        private Assign(Function<Consumer<?, ?>, Collection<TopicPartition>> topicPartitionsExtractor) {
            this.topicPartitionsExtractor = topicPartitionsExtractor;
        }

        @Override
        public void onInit(Consumer<?, ?> consumer, ConsumerRebalanceListener rebalanceListener) {
            consumer.assign(topicPartitionsExtractor.apply(consumer));
            rebalanceListener.onPartitionsAssigned(consumer.assignment());
        }

        @Override
        public void onClose(Consumer<?, ?> consumer, ConsumerRebalanceListener rebalanceListener) {
            rebalanceListener.onPartitionsRevoked(consumer.assignment());
        }
    }
}
