package io.atleon.aws.testcontainers;

import io.atleon.aws.util.AwsConfig;
import io.atleon.aws.util.SdkConfig;
import org.testcontainers.containers.localstack.LocalStackContainer;
import org.testcontainers.utility.DockerImageName;

import java.net.URI;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Extension of {@link LocalStackContainer} that is a bit more convenient to use when testing
 * Atleon client code. Initializes with services supported by Atleon and contained in a module that
 * redefines certain AWS SDK V1 classes that the parent Container requires for class loading, but
 * does not actually need/use. Also provides convenience methods that help avoid direct dependency
 * on Testcontainers.
 */
public class AtleonLocalStackContainer extends LocalStackContainer {

    public AtleonLocalStackContainer() {
        super(DockerImageName.parse("localstack/localstack").withTag("4.14.0"));
        withServices(Service.SNS, Service.SQS);
    }

    public static AtleonLocalStackContainer createAndStart() {
        AtleonLocalStackContainer container = new AtleonLocalStackContainer();
        container.start();
        return container;
    }

    public Map<String, Object> clientProperties() {
        Map<String, Object> properties = new LinkedHashMap<>();
        properties.put(AwsConfig.CREDENTIALS_PROVIDER_TYPE_CONFIG, AwsConfig.CREDENTIALS_PROVIDER_TYPE_STATIC);
        properties.put(AwsConfig.CREDENTIALS_ACCESS_KEY_ID_CONFIG, getAccessKey());
        properties.put(AwsConfig.CREDENTIALS_SECRET_ACCESS_KEY_CONFIG, getSecretKey());
        properties.put(AwsConfig.REGION_CONFIG, getRegion());
        properties.put(SdkConfig.SNS_ENDPOINT_OVERRIDE_CONFIG, getSnsEndpointOverride());
        properties.put(SdkConfig.SQS_ENDPOINT_OVERRIDE_CONFIG, getSqsEndpointOverride());
        return properties;
    }

    public URI getSnsEndpointOverride() {
        return getEndpointOverride(Service.SNS);
    }

    public URI getSqsEndpointOverride() {
        return getEndpointOverride(Service.SQS);
    }
}
