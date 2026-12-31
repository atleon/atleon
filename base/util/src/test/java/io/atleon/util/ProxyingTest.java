package io.atleon.util;

import org.junit.jupiter.api.Test;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntUnaryOperator;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProxyingTest {

    @Test
    public void interfaceComposite_givenNoImplementations_expectsIllegalArgumentException() {
        assertThrows(
                IllegalArgumentException.class,
                () -> Proxying.interfaceComposite(Configurable.class, Collections.emptyList()));
    }

    @Test
    public void interfaceComposite_givenNonInterface_expectsIllegalArgumentException() {
        assertThrows(IllegalArgumentException.class, () -> Proxying.interfaceComposite(String.class, List.of("value")));
    }

    @Test
    public void interfaceComposite_givenNonPublicInterface_expectsIllegalArgumentException() {
        NonPublicListener listener = () -> {};

        IllegalArgumentException error = assertThrows(
                IllegalArgumentException.class,
                () -> Proxying.interfaceComposite(NonPublicListener.class, List.of(listener)));

        assertEquals("Type to proxy must be a public interface", error.getMessage());
    }

    @Test
    public void interfaceComposite_givenSingleImplementation_expectsItsResult() {
        Object expected = new Object();
        Supplier<?> composite = Proxying.interfaceComposite(Supplier.class, List.of(() -> expected));

        assertSame(expected, composite.get());
    }

    @Test
    public void interfaceComposite_givenObjectMethods_expectsProxyIdentity() {
        Runnable delegate = () -> {};
        Runnable composite = Proxying.interfaceComposite(Runnable.class, List.of(delegate));

        assertProxyIdentity(composite, composite);
        assertFalse(composite.equals(delegate));
        assertFalse(delegate.equals(composite));
    }

    @Test
    public void interfaceComposite_givenMultipleImplementations_expectsOrderedDelegationAndLastResult() {
        List<String> invocations = new ArrayList<>();
        IntUnaryOperator first = value -> {
            invocations.add("first:" + value);
            return value + 1;
        };
        IntUnaryOperator second = value -> {
            invocations.add("second:" + value);
            return value + 2;
        };
        IntUnaryOperator last = value -> {
            invocations.add("last:" + value);
            return value + 3;
        };
        IntUnaryOperator composite = Proxying.interfaceComposite(IntUnaryOperator.class, List.of(first, second, last));

        assertEquals(13, composite.applyAsInt(10));
        assertEquals(List.of("first:10", "second:10", "last:10"), invocations);
    }

    @Test
    public void interfaceComposite_givenVoidMethod_expectsDelegationToAllImplementations() {
        List<Map<String, ?>> invocationArgs = new ArrayList<>();
        Configurable first = invocationArgs::add;
        Configurable last = invocationArgs::add;
        Configurable composite = Proxying.interfaceComposite(Configurable.class, List.of(first, last));
        Map<String, String> properties = Collections.singletonMap("key", "value");

        composite.configure(properties);

        assertEquals(List.of(properties, properties), invocationArgs);
    }

    @Test
    public void interfaceComposite_givenThrowingImplementation_expectsExceptionAndAllInvocations() {
        List<String> invocations = new ArrayList<>();
        IllegalStateException expected = new IllegalStateException("delegate failure");
        Runnable first = () -> invocations.add("first");
        Runnable throwing = () -> {
            invocations.add("throwing");
            throw expected;
        };
        Runnable last = () -> invocations.add("last");
        Runnable composite = Proxying.interfaceComposite(Runnable.class, List.of(first, throwing, last));

        assertSame(expected, assertThrows(IllegalStateException.class, composite::run));
        assertEquals(List.of("first", "throwing", "last"), invocations);
        assertEquals(0, expected.getSuppressed().length);
    }

    @Test
    public void interfaceComposite_givenMultipleFailures_expectsFirstWithSubsequentFailuresSuppressed() {
        List<String> invocations = new ArrayList<>();
        IllegalStateException firstError = new IllegalStateException("first failure");
        IllegalArgumentException secondError = new IllegalArgumentException("second failure");
        AssertionError thirdError = new AssertionError("third failure");
        Runnable first = () -> {
            invocations.add("first");
            throw firstError;
        };
        Runnable second = () -> {
            invocations.add("second");
            throw secondError;
        };
        Runnable third = () -> {
            invocations.add("third");
            throw thirdError;
        };
        Runnable last = () -> invocations.add("last");
        Runnable composite = Proxying.interfaceComposite(Runnable.class, List.of(first, second, third, last));

        IllegalStateException actual = assertThrows(IllegalStateException.class, composite::run);

        assertSame(firstError, actual);
        assertEquals(List.of("first", "second", "third", "last"), invocations);
        assertArrayEquals(new Throwable[] {secondError, thirdError}, actual.getSuppressed());
    }

    @Test
    public void interfaceComposite_givenDeclaredCheckedException_expectsUnwrappedException() {
        IOException expected = new IOException("delegate failure");
        Closeable implementation = () -> {
            throw expected;
        };
        Closeable composite = Proxying.interfaceComposite(Closeable.class, List.of(implementation));

        assertSame(expected, assertThrows(IOException.class, composite::close));
    }

    @Test
    public void interfaceComposite_givenRepeatedExceptionInstance_expectsExceptionAndAllInvocations() {
        IllegalStateException expected = new IllegalStateException("shared failure");
        List<String> invocations = new ArrayList<>();
        Runnable throwing = () -> {
            invocations.add("throwing");
            throw expected;
        };
        Runnable last = () -> invocations.add("last");
        Runnable composite = Proxying.interfaceComposite(Runnable.class, List.of(throwing, throwing, last));

        assertSame(expected, assertThrows(IllegalStateException.class, composite::run));
        assertEquals(List.of("throwing", "throwing", "last"), invocations);
        assertEquals(0, expected.getSuppressed().length);
    }

    @Test
    public void interfaceComposite_givenMultipleCheckedExceptions_expectsFirstWithSubsequentExceptionSuppressed() {
        IOException firstError = new IOException("first failure");
        IOException secondError = new IOException("second failure");
        Closeable first = () -> {
            throw firstError;
        };
        Closeable second = () -> {
            throw secondError;
        };
        Closeable composite = Proxying.interfaceComposite(Closeable.class, List.of(first, second));

        IOException actual = assertThrows(IOException.class, composite::close);

        assertSame(firstError, actual);
        assertArrayEquals(new Throwable[] {secondError}, actual.getSuppressed());
    }

    @Test
    public void interfaceMethods_givenNonInterface_expectsIllegalArgumentException() {
        assertThrows(
                IllegalArgumentException.class,
                () -> Proxying.interfaceMethods(ProxyingTest.class, (method, args) -> null));
    }

    @Test
    public void interfaceMethods_givenNonPublicInterface_expectsIllegalArgumentException() {
        IllegalArgumentException error = assertThrows(
                IllegalArgumentException.class,
                () -> Proxying.interfaceMethods(NonPublicListener.class, (method, args) -> null));

        assertEquals("Type to proxy must be a public interface", error.getMessage());
    }

    @Test
    public void interfaceMethods_givenDelegateMethod_expectsProxiedDelegation() {
        AtomicReference<Object[]> invocationArgs = new AtomicReference<>();

        Configurable configurable = Proxying.interfaceMethods(Configurable.class, (method, args) -> {
            invocationArgs.set(args);
            return null;
        });

        Map<String, String> properties = Collections.singletonMap("key", "value");
        configurable.configure(properties);

        assertNotNull(invocationArgs.get());
        assertEquals(1, invocationArgs.get().length);
        assertEquals(properties, invocationArgs.get()[0]);
    }

    @Test
    public void interfaceMethods_givenObjectMethods_expectsProxyIdentityWithoutHandlerInvocation() {
        Runnable proxy = Proxying.interfaceMethods(Runnable.class, (method, args) -> {
            throw new AssertionError("Object methods must not reach the handler: " + method);
        });

        assertProxyIdentity(proxy, proxy);
    }

    @SuppressWarnings("EqualsNull") // Intentionally test the Object.equals contract.
    private static void assertProxyIdentity(Object expected, Object proxy) {
        assertTrue(proxy.equals(expected));
        assertFalse(proxy.equals(null));
        assertFalse(proxy.equals(new Object()));
        assertEquals(System.identityHashCode(proxy), proxy.hashCode());
        assertEquals(
                proxy.getClass().getName() + "@" + Integer.toHexString(System.identityHashCode(proxy)),
                proxy.toString());
    }

    interface NonPublicListener {

        void onEvent();
    }
}
