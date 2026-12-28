package io.atleon.aws.sns;

import io.atleon.aws.testcontainers.AtleonLocalStackContainer;
import io.atleon.core.Alo;
import io.atleon.core.ComposedAlo;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;

import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AloSnsSenderTest {

    @AutoClose
    private static final AtleonLocalStackContainer CONTAINER = AtleonLocalStackContainer.createAndStart();

    private static final SnsTestSupport SNS_TEST_SUPPORT = new SnsTestSupport(CONTAINER);

    private final String topicArn = SNS_TEST_SUPPORT.createRandomTopic();

    @AutoClose
    private final AloSnsSender<String> sender = AloSnsSender.create(SNS_TEST_SUPPORT.configSource());

    @Test
    public void sendAloMessages_givenResultCallbacks_expectsPropagationToOriginatingData() {
        AtomicBoolean acknowledged = new AtomicBoolean(false);
        AtomicReference<Throwable> nacknowledgement = new AtomicReference<>(null);

        Alo<SnsMessage<String>> aloSnsMessage = new ComposedAlo<>(
                ComposedSnsMessage.fromBody(UUID.randomUUID().toString()),
                () -> acknowledged.set(true),
                nacknowledgement::set);

        sender.sendAloMessages(Flux.just(aloSnsMessage), topicArn)
                .consumeAloAndGet(alo -> {
                    Alo.acknowledge(alo);
                    Alo.nacknowledge(alo, new RuntimeException());
                })
                .then()
                .block();

        assertTrue(acknowledged.get());
        assertNotNull(nacknowledgement.get());
    }
}
