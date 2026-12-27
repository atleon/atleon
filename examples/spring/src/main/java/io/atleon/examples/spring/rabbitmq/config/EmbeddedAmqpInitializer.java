package io.atleon.examples.spring.rabbitmq.config;

import io.atleon.amqp.embedded.EmbeddedAmqpNode;
import org.springframework.boot.EnvironmentPostProcessor;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ApplicationListener;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.MapPropertySource;

import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class EmbeddedAmqpInitializer implements EnvironmentPostProcessor {

    @Override
    public void postProcessEnvironment(ConfigurableEnvironment environment, SpringApplication application) {
        Set<String> activeProfiles = Stream.of(environment.getActiveProfiles()).collect(Collectors.toSet());
        if (activeProfiles.contains("rabbitmq") && !activeProfiles.contains("integrationTest")) {
            EmbeddedAmqpNode embeddedAmqpNode = EmbeddedAmqpNode.start();
            application.addListeners((ApplicationListener<ContextClosedEvent>) __ -> embeddedAmqpNode.stop());
            environment
                    .getPropertySources()
                    .addFirst(new MapPropertySource("embedded-amqp", createProperties(embeddedAmqpNode)));
        }
    }

    private static Map<String, Object> createProperties(EmbeddedAmqpNode embeddedAmqpNode) {
        return embeddedAmqpNode.rabbitMQConnectionProperties().entrySet().stream()
                .collect(Collectors.toMap(it -> "vars.rabbitmq." + it.getKey(), Map.Entry::getValue));
    }
}
