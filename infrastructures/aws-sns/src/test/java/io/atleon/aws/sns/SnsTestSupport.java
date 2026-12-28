package io.atleon.aws.sns;

import io.atleon.aws.sqs.AtleonSqsAsyncClientSupplier;
import io.atleon.aws.sqs.ConfigurableSqsAsyncClientSupplier;
import io.atleon.aws.testcontainers.AtleonLocalStackContainer;
import software.amazon.awssdk.services.sns.SnsAsyncClient;
import software.amazon.awssdk.services.sns.model.CreateTopicRequest;
import software.amazon.awssdk.services.sns.model.SubscribeRequest;
import software.amazon.awssdk.services.sqs.SqsAsyncClient;
import software.amazon.awssdk.services.sqs.model.CreateQueueRequest;
import software.amazon.awssdk.services.sqs.model.CreateQueueResponse;
import software.amazon.awssdk.services.sqs.model.GetQueueAttributesRequest;
import software.amazon.awssdk.services.sqs.model.QueueAttributeName;
import software.amazon.awssdk.services.sqs.model.SetQueueAttributesRequest;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

public final class SnsTestSupport {

    private final Map<String, Object> clientProperties;

    public SnsTestSupport(AtleonLocalStackContainer container) {
        this(container.clientProperties());
    }

    public SnsTestSupport(Map<String, Object> clientProperties) {
        this.clientProperties = clientProperties;
    }

    public SnsConfigSource configSource() {
        return SnsConfigSource.named("test")
                .withAll(clientProperties)
                .with(AloSnsSender.BODY_SERIALIZER_CONFIG, StringBodySerializer.class.getName());
    }

    public String createRandomTopic() {
        CreateTopicRequest request =
                CreateTopicRequest.builder().name("topic-" + UUID.randomUUID()).build();
        return executeOnSnsClient(it -> it.createTopic(request)).topicArn();
    }

    public String createRandomSqsQueueSubscribedToTopic(String topicArn) {
        // Create queue that will be subscribed to SNS topic
        CreateQueueRequest createQueueRequest = CreateQueueRequest.builder()
                .queueName("queue-" + UUID.randomUUID())
                .build();
        CreateQueueResponse createQueueResponse = executeOnSqsClient(it -> it.createQueue(createQueueRequest));

        // Get attributes from created SQS queue needed for subsequent policy setting
        GetQueueAttributesRequest getQueueAttributesRequest = GetQueueAttributesRequest.builder()
                .queueUrl(createQueueResponse.queueUrl())
                .attributeNames(QueueAttributeName.QUEUE_ARN)
                .build();
        String queueArn = executeOnSqsClient(it -> it.getQueueAttributes(getQueueAttributesRequest))
                .attributes()
                .get(QueueAttributeName.QUEUE_ARN);

        // Build SQS policy for allowing SNS to publish from provided topic to created queue
        String policyJson =
                """
            {
              "Version": "2012-10-17",
              "Id": "%s",
              "Statement": [
                {
                  "Sid": "topic-subscription-%s",
                  "Effect": "Allow",
                  "Principal": "*",
                  "Action": "sqs:SendMessage",
                  "Resource": "%s",
                  "Condition": {
                    "ArnEquals": {
                      "aws:SourceArn": "%s"
                    }
                  }
                }
              ]
            }
            """
                        .formatted(UUID.randomUUID(), topicArn, queueArn, topicArn);

        // Set the built policy on the SQS queue
        SetQueueAttributesRequest setQueueAttributesRequest = SetQueueAttributesRequest.builder()
                .queueUrl(createQueueResponse.queueUrl())
                .attributes(Map.of(QueueAttributeName.POLICY, policyJson))
                .build();
        executeOnSqsClient(it -> it.setQueueAttributes(setQueueAttributesRequest));

        // Subscribe the queue to the topic; Enable 'raw' message delivery to avoid unnecessary
        // JSON wrapping with metadata
        SubscribeRequest subscribeRequest = SubscribeRequest.builder()
                .topicArn(topicArn)
                .protocol("sqs")
                .endpoint(queueArn)
                .attributes(Map.of("RawMessageDelivery", "true"))
                .build();
        executeOnSnsClient(it -> it.subscribe(subscribeRequest));

        return createQueueResponse.queueUrl();
    }

    private <T> T executeOnSnsClient(Function<SnsAsyncClient, CompletableFuture<T>> function) {
        ConfigurableSnsAsyncClientSupplier clientSupplier = new AtleonSnsAsyncClientSupplier();
        clientSupplier.configure(clientProperties);
        try (var client = clientSupplier.getClient()) {
            return function.apply(client).join();
        }
    }

    private <T> T executeOnSqsClient(Function<SqsAsyncClient, CompletableFuture<T>> function) {
        ConfigurableSqsAsyncClientSupplier clientSupplier = new AtleonSqsAsyncClientSupplier();
        clientSupplier.configure(clientProperties);
        try (var client = clientSupplier.getClient()) {
            return function.apply(client).join();
        }
    }
}
