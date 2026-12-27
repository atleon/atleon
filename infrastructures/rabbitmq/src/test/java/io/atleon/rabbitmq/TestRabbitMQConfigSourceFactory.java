package io.atleon.rabbitmq;

import java.util.Map;

public final class TestRabbitMQConfigSourceFactory {

    private TestRabbitMQConfigSourceFactory() {}

    public static RabbitMQConfigSource createStringSource(Map<String, Object> connectionProperties) {
        return RabbitMQConfigSource.named("test-rabbitmq")
                .withAll(connectionProperties)
                .with(AloRabbitMQSender.BODY_SERIALIZER_CONFIG, StringBodySerializer.class.getName())
                .with(AloRabbitMQReceiver.BODY_DESERIALIZER_CONFIG, StringBodyDeserializer.class.getName());
    }
}
