package io.atleon.kafka;

import io.atleon.core.Alo;
import io.atleon.kafka.embedded.EmbeddedKafkaNode;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.Collections;
import java.util.UUID;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class EmbeddedRecordTest {

    @AutoClose("stop")
    private static final EmbeddedKafkaNode KAFKA_NODE = EmbeddedKafkaNode.start();

    private static final KafkaConfigSource KAFKA_CONFIG_SOURCE =
            TestKafkaConfigSourceFactory.createSource(KAFKA_NODE.bootstrapServersConnect());

    private final String TOPIC = KAFKA_NODE.createRandomTopicNow(EmbeddedRecordTest.class.getSimpleName());

    @AutoClose
    private final AloKafkaSender<String, String> sender = AloKafkaSender.create(KAFKA_CONFIG_SOURCE);

    @Test
    public void receiveAloValues_givenSentRecord_expectsMatchingValue() {
        String value = UUID.randomUUID().toString();

        sender.sendValues(Mono.just(value), TOPIC, Function.identity()).then().block();

        AloKafkaReceiver.<Object, String>create(KAFKA_CONFIG_SOURCE)
                .receiveAloValues(Collections.singletonList(TOPIC))
                .as(StepVerifier::create)
                .consumeNextWith(aloString -> {
                    assertEquals(value, aloString.get());
                    Alo.acknowledge(aloString);
                })
                .thenCancel()
                .verify(Duration.ofSeconds(30));
    }
}
