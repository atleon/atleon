package io.atleon.examples.spring.kafka.config;

import io.atleon.kafka.embedded.EmbeddedKafkaNode;
import org.springframework.boot.EnvironmentPostProcessor;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ApplicationListener;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.MapPropertySource;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class EmbeddedKafkaInitializer implements EnvironmentPostProcessor {

    @Override
    public void postProcessEnvironment(ConfigurableEnvironment environment, SpringApplication application) {
        Set<String> activeProfiles = Stream.of(environment.getActiveProfiles()).collect(Collectors.toSet());
        if (activeProfiles.contains("kafka") && !activeProfiles.contains("integrationTest")) {
            EmbeddedKafkaNode embeddedKafkaNode = EmbeddedKafkaNode.start();
            application.addListeners((ApplicationListener<ContextClosedEvent>) __ -> embeddedKafkaNode.stop());
            environment
                    .getPropertySources()
                    .addFirst(new MapPropertySource("embedded-kafka", createProperties(embeddedKafkaNode)));
        }
    }

    private static Map<String, Object> createProperties(EmbeddedKafkaNode embeddedKafkaNode) {
        Map<String, Object> properties = new HashMap<>();
        properties.put("vars.kafka.bootstrap.servers", embeddedKafkaNode.bootstrapServersConnect());
        return properties;
    }
}
