package io.atleon.examples.spring.kafka;

import io.atleon.core.Alo;
import io.atleon.kafka.AloKafkaReceiver;
import io.atleon.kafka.AloKafkaSender;
import io.atleon.kafka.KafkaConfigSource;
import io.atleon.kafka.embedded.EmbeddedKafkaNode;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.LongSerializer;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.support.TestPropertySourceUtils;

import java.time.Duration;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

@SpringBootTest
@ContextConfiguration(initializers = IntegrationTest.Initializer.class)
@ActiveProfiles("integrationTest")
@DirtiesContext
public class IntegrationTest {

    @AutoClose("stop")
    private static final EmbeddedKafkaNode KAFKA_NODE = EmbeddedKafkaNode.start();

    private static final String INPUT_TOPIC = "example-kafka-input-topic";

    private static final String OUTPUT_TOPIC = "example-kafka-output-topic";

    @Autowired
    private Consumer<Number> specialNumberConsumer; // Known mock from Test Configuration

    @Test
    public void primeNumbersAreProcessed() {
        long primeNumber = 10247693;

        produceNumber(primeNumber);

        assertTrue(numberProduced(primeNumber, Duration.ofSeconds(10L)));
        verify(specialNumberConsumer, timeout(10000)).accept(eq(primeNumber));
    }

    private void produceNumber(Number number) {
        KafkaConfigSource configSource = baseKafkaConfigSource()
                .withKeySerializer(LongSerializer.class)
                .withValueSerializer(LongSerializer.class);
        try (AloKafkaSender<Long, Long> sender = AloKafkaSender.create(configSource)) {
            ProducerRecord<Long, Long> record =
                    new ProducerRecord<>(INPUT_TOPIC, number.longValue(), number.longValue());
            sender.sendRecord(record).block();
        }
    }

    private boolean numberProduced(Number number, Duration timeout) {
        return baseKafkaConfigSource()
                .withConsumerGroupId(IntegrationTest.class.getName())
                .with(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
                .withKeyDeserializer(LongDeserializer.class)
                .withValueDeserializer(LongDeserializer.class)
                .as(AloKafkaReceiver::<Long, Long>create)
                .receiveAloValues(OUTPUT_TOPIC)
                .consumeAloAndGet(Alo::acknowledge)
                .any(number::equals)
                .blockOptional(timeout)
                .orElse(false);
    }

    private static KafkaConfigSource baseKafkaConfigSource() {
        return KafkaConfigSource.useClientIdAsName()
                .withClientId("integration-test")
                .withBootstrapServers(KAFKA_NODE.bootstrapServersConnect());
    }

    public static final class Initializer implements ApplicationContextInitializer<ConfigurableApplicationContext> {

        @Override
        public void initialize(ConfigurableApplicationContext applicationContext) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(
                    applicationContext,
                    "vars.kafka.bootstrap.servers=" + KAFKA_NODE.bootstrapServersConnect(),
                    "stream.kafka.input.topic=" + INPUT_TOPIC,
                    "stream.kafka.output.topic=" + OUTPUT_TOPIC);
        }
    }

    @TestConfiguration
    public static class Configuration {

        @Bean("specialNumberConsumer")
        public Consumer<Number> specialNumberConsumer() {
            return mock(Consumer.class);
        }
    }
}
