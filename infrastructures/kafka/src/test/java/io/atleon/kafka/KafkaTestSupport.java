package io.atleon.kafka;

import io.atleon.kafka.embedded.EmbeddedKafkaNode;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;

public final class KafkaTestSupport {

    private final String bootstrapServers;

    public KafkaTestSupport(EmbeddedKafkaNode embeddedKafkaNode) {
        this(embeddedKafkaNode.bootstrapServersConnect());
    }

    public KafkaTestSupport(String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
    }

    public KafkaConfigSource configSource() {
        return KafkaConfigSource.useClientIdAsName()
                .with(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
                .with(CommonClientConfigs.CLIENT_ID_CONFIG, "test-client")
                .with(AloKafkaReceiver.AUTO_INCREMENT_CLIENT_ID_CONFIG, true)
                .with(AloKafkaSender.AUTO_INCREMENT_CLIENT_ID_CONFIG, true)
                .with(ConsumerConfig.GROUP_ID_CONFIG, "test-group-" + UUID.randomUUID())
                .with(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
                .with(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 1) // Guard against embedded flakiness
                .with(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName())
                .with(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName())
                .with(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName())
                .with(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    }

    public String createRandomTopic() {
        try {
            String name = "topic-" + UUID.randomUUID();
            Collection<NewTopic> newTopics = List.of(new NewTopic(name, Optional.empty(), Optional.empty()));
            executeOnAdmin(it -> it.createTopics(newTopics).all());
            return name;
        } catch (Exception e) {
            throw new IllegalStateException("Failed to create random topic", e);
        }
    }

    private void executeOnAdmin(Function<Admin, KafkaFuture<?>> function) throws Exception {
        Map<String, Object> adminProps = Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        try (Admin admin = Admin.create(adminProps)) {
            function.apply(admin).get();
        }
    }
}
