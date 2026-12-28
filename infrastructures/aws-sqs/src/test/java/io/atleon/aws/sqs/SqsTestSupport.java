package io.atleon.aws.sqs;

import io.atleon.aws.testcontainers.AtleonLocalStackContainer;
import software.amazon.awssdk.services.sqs.SqsAsyncClient;
import software.amazon.awssdk.services.sqs.model.CreateQueueRequest;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

public final class SqsTestSupport {

    private final Map<String, Object> clientProperties;

    public SqsTestSupport(AtleonLocalStackContainer container) {
        this(container.clientProperties());
    }

    public SqsTestSupport(Map<String, Object> clientProperties) {
        this.clientProperties = clientProperties;
    }

    public SqsConfigSource configSource() {
        return SqsConfigSource.named("test")
                .withAll(clientProperties)
                .with(AloSqsSender.BODY_SERIALIZER_CONFIG, StringBodySerializer.class.getName())
                .with(AloSqsReceiver.BODY_DESERIALIZER_CONFIG, StringBodyDeserializer.class.getName());
    }

    public String createRandomQueue() {
        CreateQueueRequest request = CreateQueueRequest.builder()
                .queueName("queue-" + UUID.randomUUID())
                .build();
        return executeOnClient(it -> it.createQueue(request)).queueUrl();
    }

    private <T> T executeOnClient(Function<SqsAsyncClient, CompletableFuture<T>> function) {
        ConfigurableSqsAsyncClientSupplier clientSupplier = new AtleonSqsAsyncClientSupplier();
        clientSupplier.configure(clientProperties);
        try (var client = clientSupplier.getClient()) {
            return function.apply(client).join();
        }
    }
}
