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

    private static final KafkaTestSupport KAFKA_TEST_SUPPORT = new KafkaTestSupport(KAFKA_NODE);

    private final String TOPIC = KAFKA_TEST_SUPPORT.createRandomTopic();

    @AutoClose
    private final AloKafkaSender<String, String> sender = AloKafkaSender.create(KAFKA_TEST_SUPPORT.configSource());

    @Test
    public void receiveAloValues_givenSentRecord_expectsMatchingValue() {
        String value = UUID.randomUUID().toString();

        sender.sendValues(Mono.just(value), TOPIC, Function.identity()).then().block();

        AloKafkaReceiver.<Object, String>create(KAFKA_TEST_SUPPORT.configSource())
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
