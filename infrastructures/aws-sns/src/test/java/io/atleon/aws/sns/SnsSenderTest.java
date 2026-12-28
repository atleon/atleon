package io.atleon.aws.sns;

import io.atleon.aws.sqs.SqsReceiver;
import io.atleon.aws.sqs.SqsReceiverMessage;
import io.atleon.aws.sqs.SqsReceiverOptions;
import io.atleon.aws.testcontainers.AtleonLocalStackContainer;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;

import java.util.Collections;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SnsSenderTest {

    @AutoClose
    private static final AtleonLocalStackContainer CONTAINER = AtleonLocalStackContainer.createAndStart();

    private static final SnsTestSupport SNS_TEST_SUPPORT = new SnsTestSupport(CONTAINER);

    private final String topicArn = SNS_TEST_SUPPORT.createRandomTopic();

    private final String queueUrl = SNS_TEST_SUPPORT.createRandomSqsQueueSubscribedToTopic(topicArn);

    @AutoClose
    private final SnsSender sender = SnsSender.create(newSenderOptions());

    @Test
    public void send_givenSingleMessage_expectsMessageReceivedBySubscriber() {
        String messageBody = UUID.randomUUID().toString();

        sender.send(toSenderMessage(messageBody), SnsAddress.topicArn(topicArn))
                .then()
                .block();

        Set<String> receivedBodies = SqsReceiver.create(newReceiverOptions())
                .receiveManual(queueUrl)
                .doOnNext(SqsReceiverMessage::delete)
                .map(SqsReceiverMessage::body)
                .take(1)
                .collect(Collectors.toSet())
                .block();

        assertEquals(Collections.singleton(messageBody), receivedBodies);
    }

    @Test
    public void send_givenMultipleMessages_expectsAllMessagesReceivedBySubscriber() {
        Set<String> messageBodies = IntStream.range(0, 10)
                .mapToObj(i -> UUID.randomUUID().toString())
                .collect(Collectors.toSet());

        Flux.fromIterable(messageBodies)
                .map(SnsSenderTest::toSenderMessage)
                .transform(messages -> sender.send(messages, topicArn))
                .then()
                .block();

        Set<String> receivedBodies = SqsReceiver.create(newReceiverOptions())
                .receiveManual(queueUrl)
                .doOnNext(SqsReceiverMessage::delete)
                .map(SqsReceiverMessage::body)
                .take(messageBodies.size())
                .collect(Collectors.toSet())
                .block();

        assertEquals(messageBodies, receivedBodies);
    }

    private SnsSenderOptions newSenderOptions() {
        return SnsSenderOptions.newBuilder()
                .clientProperties(CONTAINER.clientProperties())
                .build();
    }

    private SqsReceiverOptions newReceiverOptions() {
        return SqsReceiverOptions.newBuilder()
                .clientProperties(CONTAINER.clientProperties())
                .build();
    }

    private static SnsSenderMessage<Void> toSenderMessage(String body) {
        return SnsSenderMessage.<Void>newBuilder().body(body).build();
    }
}
