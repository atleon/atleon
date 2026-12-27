package io.atleon.util;

import java.io.IOException;

/**
 * Analog of {@link java.util.function.Consumer}, but (potentially) throws {@link IOException}.
 */
@FunctionalInterface
public interface IOConsumer<T> {
    void accept(T t) throws IOException;
}
