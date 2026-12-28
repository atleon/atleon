package io.atleon.examples.parallelism;

import io.atleon.core.Alo;
import io.atleon.kafka.AloKafkaReceiver;
import io.atleon.kafka.AloKafkaSender;
import io.atleon.kafka.ConsumerRecordExtraction;
import io.atleon.kafka.KafkaConfigSource;
import io.atleon.kafka.embedded.EmbeddedKafkaNode;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.function.Function;

/**
 * This example demonstrates how to process Kafka records on a thread-per-topic-partition basis
 */
public class KafkaTopicPartitionParallelism {

    private static final EmbeddedKafkaNode KAFKA_NODE = EmbeddedKafkaNode.start(it -> it.numPartitions(12));

    private static final String TOPIC = "TOPIC";

    private static final int NUM_SAMPLES = 10000;

    private static final long MAX_SLEEP_MILLIS = 10;

    public static void main(String[] args) throws Exception {
        // Step 1) Create Kafka Config for Producer that backs Sender
        KafkaConfigSource kafkaSenderConfig = KafkaConfigSource.useClientIdAsName()
                .with(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, KAFKA_NODE.bootstrapServersConnect())
                .with(CommonClientConfigs.CLIENT_ID_CONFIG, KafkaArbitraryParallelism.class.getSimpleName())
                .with(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName())
                .with(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName())
                .with(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 1); // Embedded Kafka workaround

        // Step 2) Create Kafka Config for Consumer that backs Receiver. Note that we set the auto
        // offset reset to earliest such that subsequently produced Records are processed. We also
        // set a polling strategy that polling batch size that works around the Kafka client's bias
        // toward polling one partition at a time under lag.
        KafkaConfigSource kafkaReceiverConfig = KafkaConfigSource.useClientIdAsName()
                .with(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, KAFKA_NODE.bootstrapServersConnect())
                .with(CommonClientConfigs.CLIENT_ID_CONFIG, KafkaArbitraryParallelism.class.getSimpleName())
                .with(ConsumerConfig.GROUP_ID_CONFIG, KafkaArbitraryParallelism.class.getSimpleName())
                .with(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
                .with(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName())
                .with(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName())
                .with(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 10)
                .with(AloKafkaReceiver.POLL_STRATEGY_FACTORY_CONFIG, "greatest-batch-lag");

        // Step 3) Apply stream processing to the Kafka topic we'll produce records to. The
        // "processing" in this case introduces a superficial blocking sleep which might mimic an
        // IO-bound process.
        CountDownLatch latch = new CountDownLatch(NUM_SAMPLES);
        Disposable processing = AloKafkaReceiver.<String, String>create(kafkaReceiverConfig)
                .receiveAloRecords(TOPIC)
                .groupBy(ConsumerRecordExtraction::topicPartition, Integer.MAX_VALUE)
                .innerPublishOn(Schedulers.boundedElastic())
                .innerMap(KafkaTopicPartitionParallelism::process)
                .flatMapAlo()
                .consumeAloAndGet(Alo::acknowledge)
                .subscribe(string -> latch.countDown());

        // Step 4) Produce random UUIDs to the topic we're processing above
        AloKafkaSender<String, String> sender = AloKafkaSender.create(kafkaSenderConfig);
        Flux.range(0, NUM_SAMPLES)
                .subscribeOn(Schedulers.boundedElastic())
                .map(__ -> UUID.randomUUID().toString())
                .transform(sender.sendValues(TOPIC, Function.identity()))
                .doFinally(__ -> sender.close())
                .subscribe();

        // Step 5) Await processing completion of the UUIDs we produced
        Instant begin = Instant.now();
        latch.await();

        processing.dispose();
        KAFKA_NODE.stop();
        System.out.println("Processing duration=" + Duration.between(begin, Instant.now()));
    }

    private static String process(ConsumerRecord<String, String> consumerRecord) {
        try {
            long sleepMillis = (long) (Math.random() * MAX_SLEEP_MILLIS + 1);
            String threadName = Thread.currentThread().getName();
            System.out.printf("value=%s thread=%s sleepMillis=%d%n", consumerRecord.value(), threadName, sleepMillis);
            Thread.sleep(sleepMillis);
        } catch (Exception e) {
            System.err.println("Failed to sleep");
        }
        return consumerRecord.value().toUpperCase();
    }
}
