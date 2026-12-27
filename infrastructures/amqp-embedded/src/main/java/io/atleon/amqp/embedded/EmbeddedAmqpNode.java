package io.atleon.amqp.embedded;

import com.rabbitmq.client.ConnectionFactoryConfigurator;
import io.atleon.util.ConfigLoading;
import io.atleon.util.IOConsumer;
import org.apache.qpid.server.SystemLauncher;
import org.apache.qpid.server.model.SystemConfig;

import java.io.IOException;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.UnaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Emulates a locally runnable AMQP node, mainly intended for usage in tests and/or demos.
 * Explicitly <b>NOT</b> intended for production deployment/usage.
 * <p>
 * References:
 * <ul>
 *     <li><a href="https://cwiki.apache.org/confluence/display/qpid/How+to+embed+Qpid+Broker-J">"How-To"</a></li>
 *     <li><a href="http://mail-archives.apache.org/mod_mbox/qpid-users/202002.mbox/%3CCAP3WMuQ3ehJG5oqS3smCQbZZnxQqQvp=HUCsrSyCQvLkHUFobA@mail.gmail.com%3E">Logging nuances</a></li>
 * </ul>
 */
public final class EmbeddedAmqpNode {

    private static final String PORT_PROPERTY = "port";

    private static final String USERNAME_PROPERTY = "username";

    private static final String PASSWORD_PROPERTY = "password";

    private static final Pattern SEMVER_PATTERN = Pattern.compile("^(\\d+)\\.(\\d+)\\..*");

    private final Map<String, Object> attributes;

    private final SystemLauncher systemLauncher;

    private EmbeddedAmqpNode(Map<String, Object> attributes, SystemLauncher systemLauncher) {
        this.attributes = attributes;
        this.systemLauncher = systemLauncher;
    }

    public static EmbeddedAmqpNode start() {
        return start(UnaryOperator.identity());
    }

    public static EmbeddedAmqpNode start(UnaryOperator<EmbeddedAmqpNodeOptions.Builder> customizer) {
        return start(customizer.apply(EmbeddedAmqpNodeOptions.newBuilder()).build());
    }

    public static EmbeddedAmqpNode start(EmbeddedAmqpNodeOptions options) {
        try {
            Map<String, Object> attributes = createAttributes(options);
            SystemLauncher systemLauncher = start(attributes);
            return new EmbeddedAmqpNode(attributes, systemLauncher);
        } catch (Exception e) {
            throw new IllegalStateException("Could not start embedded AMQP node", e);
        }
    }

    public void stop() {
        systemLauncher.shutdown();
    }

    public Map<String, Object> rabbitMQConnectionProperties() {
        Map<String, Object> properties = new LinkedHashMap<>();
        properties.put(ConnectionFactoryConfigurator.HOST, host());
        properties.put(ConnectionFactoryConfigurator.PORT, port());
        properties.put(ConnectionFactoryConfigurator.VIRTUAL_HOST, virtualHost());
        properties.put(ConnectionFactoryConfigurator.USERNAME, username());
        properties.put(ConnectionFactoryConfigurator.PASSWORD, password());
        return properties;
    }

    public String host() {
        return "localhost";
    }

    public int port() {
        return ConfigLoading.loadIntOrThrow(context(), PORT_PROPERTY);
    }

    public String virtualHost() {
        return "/";
    }

    public String username() {
        return ConfigLoading.loadStringOrThrow(context(), USERNAME_PROPERTY);
    }

    public String password() {
        return ConfigLoading.loadStringOrThrow(context(), PASSWORD_PROPERTY);
    }

    private Map<String, Object> context() {
        return (Map<String, Object>) attributes.get(SystemConfig.CONTEXT);
    }

    private static SystemLauncher start(Map<String, Object> attributes) throws Exception {
        SystemLauncher systemLauncher = new SystemLauncher();
        try {
            systemLauncher.startup(attributes);
            return systemLauncher;
        } catch (Exception e) {
            systemLauncher.shutdown();
            throw e;
        }
    }

    private static Map<String, Object> createAttributes(EmbeddedAmqpNodeOptions options) throws IOException {
        // Initialize workspace and allocate resources
        Path workDirectory = createTempDirectory();
        Path initialConfigurationLocation = writeInitialConfiguration(workDirectory);
        Integer port = options.port().orElse(null);
        if (port == null) {
            port = getFreeLocalPort(ServerSocket::close);
        }

        Map<String, String> context = new HashMap<>();
        context.put(PORT_PROPERTY, port.toString());
        context.put(USERNAME_PROPERTY, options.username());
        context.put(PASSWORD_PROPERTY, options.password());
        context.put(SystemConfig.QPID_WORK_DIR, workDirectory.toString());

        Map<String, Object> attributes = new HashMap<>();
        attributes.put(SystemConfig.TYPE, "JSON");
        attributes.put(SystemConfig.INITIAL_CONFIGURATION_LOCATION, initialConfigurationLocation.toString());
        attributes.put(SystemConfig.CONTEXT, context);
        return attributes;
    }

    private static Path writeInitialConfiguration(Path workDirectory) throws IOException {
        Path location = workDirectory.resolve(SystemConfig.DEFAULT_INITIAL_CONFIG_NAME);
        try (PrintWriter writer = new PrintWriter(location.toFile())) {
            writer.println("{");
            writer.println("    \"name\": \"broker\",");
            writer.println("    \"modelVersion\": \"" + deduceQpidConfigModelVersion() + "\",");
            writer.println("    \"virtualhostnodes\": [{");
            writer.println("        \"type\": \"Memory\",");
            writer.println("        \"name\": \"default\",");
            writer.println("        \"defaultVirtualHostNode\": \"true\",");
            writer.println("        \"virtualHostInitialConfiguration\": \"{\\\"type\\\": \\\"Memory\\\"}\"");
            writer.println("    }],");
            writer.println("    \"authenticationproviders\": [{");
            writer.println("        \"type\": \"Plain\",");
            writer.println("        \"name\": \"plain\",");
            writer.println("        \"users\": [{");
            writer.println("            \"type\": \"managed\",");
            writer.println("            \"name\": \"${" + USERNAME_PROPERTY + "}\",");
            writer.println("            \"password\": \"${" + PASSWORD_PROPERTY + "}\"");
            writer.println("        }],");
            writer.println("        \"secureOnlyMechanisms\": []");
            writer.println("    }],");
            writer.println("    \"ports\": [{");
            writer.println("        \"name\": \"AMQP\",");
            writer.println("        \"port\": \"${" + PORT_PROPERTY + "}\",");
            writer.println("        \"transports\": [\"TCP\"],");
            writer.println("        \"authenticationProvider\": \"plain\",");
            writer.println("        \"virtualhostaliases\": [{");
            writer.println("            \"type\": \"defaultAlias\",");
            writer.println("            \"name\": \"defaultAlias\"");
            writer.println("        }, {");
            writer.println("            \"type\": \"hostnameAlias\",");
            writer.println("            \"name\": \"hostnameAlias\"");
            writer.println("        }, {");
            writer.println("            \"type\": \"nameAlias\",");
            writer.println("            \"name\": \"nameAlias\"");
            writer.println("        }]");
            writer.println("    }]");
            writer.println("}");
            return location;
        }
    }

    private static String deduceQpidConfigModelVersion() {
        String version = SystemConfig.class.getPackage().getImplementationVersion();
        Matcher matcher = SEMVER_PATTERN.matcher(version);
        return matcher.find() ? String.format("%s.0", matcher.group(1)) : "7.0";
    }

    private static Path createTempDirectory() throws IOException {
        return Files.createTempDirectory(EmbeddedAmqpNode.class.getSimpleName() + "_" + System.currentTimeMillis());
    }

    private static int getFreeLocalPort(IOConsumer<ServerSocket> serverSocketConsumer) throws IOException {
        ServerSocket serverSocket = new ServerSocket(0);
        int localPort = serverSocket.getLocalPort();
        serverSocketConsumer.accept(serverSocket);
        return localPort;
    }
}
