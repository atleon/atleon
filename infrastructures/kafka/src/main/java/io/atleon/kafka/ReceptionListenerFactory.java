package io.atleon.kafka;

import io.atleon.util.Proxying;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Factory that provides instances of {@link ReceptionListener} upon beginning the reception of
 * records from Kafka.
 */
public interface ReceptionListenerFactory {

    /**
     * Creates a factory that always returns a no-op listener.
     */
    static ReceptionListenerFactory noOp() {
        return new NoOp();
    }

    /**
     * Creates a factory that will always return the provided listener instance for each
     * consumption process.
     */
    static ReceptionListenerFactory singleton(ReceptionListener receptionListener) {
        return () -> receptionListener;
    }

    /**
     * Invoked at subscription time to allow this factory to incorporate the provided consumer
     * properties in the configuration of subsequently-created {@link ReceptionListener} instances.
     */
    default ReceptionListenerFactory withConsumerProperties(Map<String, ?> consumerProperties) {
        return this;
    }

    ReceptionListener create();

    final class NoOp implements ReceptionListenerFactory {

        private NoOp() {}

        @Override
        public ReceptionListener create() {
            return ReceptionListener.noOp();
        }
    }

    final class Composite implements ReceptionListenerFactory {

        private final List<? extends ReceptionListenerFactory> factories;

        Composite(List<? extends ReceptionListenerFactory> factories) {
            this.factories = factories;
        }

        @Override
        public ReceptionListener create() {
            var listeners =
                    factories.stream().map(ReceptionListenerFactory::create).toList();
            return Proxying.interfaceComposite(ReceptionListener.class, listeners);
        }

        @Override
        public ReceptionListenerFactory withConsumerProperties(Map<String, ?> consumerProperties) {
            var updatedListeners = factories.stream()
                    .map(it -> it.withConsumerProperties(consumerProperties))
                    .toList();
            return new Composite(updatedListeners);
        }

        Composite plus(ReceptionListenerFactory additionalFactory) {
            List<ReceptionListenerFactory> updatedFactories = new ArrayList<>(factories);
            updatedFactories.add(additionalFactory);
            return new Composite(updatedFactories);
        }
    }
}
