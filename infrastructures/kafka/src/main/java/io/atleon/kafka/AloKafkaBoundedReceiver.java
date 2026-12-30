package io.atleon.kafka;

import io.atleon.core.AloFlux;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;

import java.util.Collection;
import java.util.Collections;

/**
 * Receiver of Kafka Records where the number of Records consumed is finite, and based on the
 * configured consumer group. This provides at-least-once semantics for discretely consuming
 * records and statefully tracking progress using the provided consumer group ID. Typical use cases
 * include:
 * - Periodically triggering "at-least-once" consumption of data
 * - Consuming data that has not yet been consumed by a group
 * <p>
 * Offsets become eligible for commitment as records and all preceding received records in the
 * same Topic-Partition are acknowledged. Eligible offsets are committed periodically and on
 * reception termination. Records from subsequent Topic-Partitions may be received while records
 * from earlier Topic-Partitions remain unacknowledged or uncommitted.
 *
 * @param <K> inbound record key type
 * @param <V> inbound record value type
 * @deprecated Use {@link AloKafkaReceiver#receiveAloRecordsUpTo(Collection, OffsetCriteria)}
 */
@Deprecated
public class AloKafkaBoundedReceiver<K, V> {

    private final KafkaConfigSource configSource;

    private AloKafkaBoundedReceiver(KafkaConfigSource configSource) {
        this.configSource = configSource;
    }

    public static <K, V> AloKafkaBoundedReceiver<K, V> create(KafkaConfigSource configSource) {
        return new AloKafkaBoundedReceiver<>(configSource);
    }

    /**
     * Creates a finite {@link AloFlux} of Kafka {@link ConsumerRecord}s for the configured consumer
     * group, with offsets committed according to acknowledgement progress within each
     * {@link TopicPartition}. Reception may advance to subsequent partitions before earlier
     * partitions are fully acknowledged or committed.
     *
     * @param topic        The topic to subscribe to
     * @param maxInclusive Where consumption should stop
     * @return An {@link AloFlux} of Kafka ConsumerRecords
     */
    public AloFlux<ConsumerRecord<K, V>> receiveAloRecordsUpTo(String topic, OffsetCriteria maxInclusive) {
        return receiveAloRecordsUpTo(Collections.singletonList(topic), maxInclusive);
    }

    /**
     * Creates a finite {@link AloFlux} of Kafka {@link ConsumerRecord}s for the configured consumer
     * group, with offsets committed according to acknowledgement progress within each
     * {@link TopicPartition}. Reception may advance to subsequent partitions before earlier
     * partitions are fully acknowledged or committed.
     *
     * @param topics       The topics to subscribe to
     * @param maxInclusive Where consumption should stop
     * @return An {@link AloFlux} of Kafka ConsumerRecords
     */
    public AloFlux<ConsumerRecord<K, V>> receiveAloRecordsUpTo(Collection<String> topics, OffsetCriteria maxInclusive) {
        return AloKafkaReceiver.<K, V>create(configSource).receiveAloRecordsUpTo(topics, maxInclusive);
    }
}
