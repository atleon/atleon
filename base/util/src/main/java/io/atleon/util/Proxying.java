package io.atleon.util;

import org.jspecify.annotations.Nullable;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.util.List;

/**
 * Utility methods for creating/managing proxies.
 */
public final class Proxying {

    public static <T> T interfaceComposite(Class<T> interfaceType, List<? extends T> implementations) {
        if (implementations.isEmpty()) {
            throw new IllegalArgumentException("Cannot create composite interface proxy with no implementations");
        }
        InvocationHandler invocationHandler = (proxy, method, args) -> {
            Throwable firstError = null;
            Object result = null;
            for (T listener : implementations) {
                try {
                    result = method.invoke(listener, args);
                } catch (Throwable error) {
                    Throwable unwrappedError = unwrap(error);
                    if (firstError == null) {
                        firstError = unwrappedError;
                    } else if (firstError != unwrappedError) {
                        firstError.addSuppressed(unwrappedError);
                    }
                }
            }
            if (firstError != null) {
                throw firstError;
            } else {
                return result;
            }
        };
        return newProxyInstanceOfInterface(interfaceType, invocationHandler);
    }

    public static <T, U extends T> U interfaceMethods(Class<T> interfaceType, MethodInvocationHandler handler) {
        InvocationHandler invocationHandler = (proxy, method, args) -> {
            try {
                return handler.invoke(method, args);
            } catch (Throwable error) {
                throw unwrap(error);
            }
        };
        return newProxyInstanceOfInterface(interfaceType, invocationHandler);
    }

    private static <T> T newProxyInstanceOfInterface(Class<?> type, InvocationHandler rawHandler) {
        if (!type.isInterface() || !Modifier.isPublic(type.getModifiers())) {
            throw new IllegalArgumentException("Type to proxy must be a public interface");
        }
        InvocationHandler invocationHandler = (proxy, method, args) -> {
            if (method.getDeclaringClass() == Object.class) {
                return switch (method.getName()) {
                    case "equals" -> proxy == args[0];
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "toString" -> proxy.getClass().getName() + "@" + Integer.toHexString(proxy.hashCode());
                    default -> throw new UnsupportedOperationException(method.toString());
                };
            } else {
                return rawHandler.invoke(proxy, method, args);
            }
        };
        return (T) Proxy.newProxyInstance(type.getClassLoader(), new Class[] {type}, invocationHandler);
    }

    private static Throwable unwrap(Throwable throwable) {
        if (throwable instanceof InvocationTargetException typedThrowable) {
            Throwable cause = typedThrowable.getCause();
            return cause != null ? cause : throwable;
        } else {
            return throwable;
        }
    }

    public interface MethodInvocationHandler {

        @Nullable
        Object invoke(Method method, Object[] args) throws ReflectiveOperationException;
    }
}
