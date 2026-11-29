package com.monitoring.client;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.util.Properties;

/**
 * Central D9: reads client.properties; the Central WebSocket URL is configurable.
 * The file value can be overridden without a rebuild (e.g. in Docker): system property {@code central.ws.url}
 * wins, then environment variable {@code CENTRAL_WS_URL}, then the file.
 */
public record ClientConfig(URI centralUrl) {

    public static final String RESOURCE = "client.properties";
    public static final String URL_PROPERTY = "central.ws.url";
    public static final String URL_ENV = "CENTRAL_WS_URL";

    public static ClientConfig loadFromClasspath() {
        try (InputStream in = ClientConfig.class.getClassLoader().getResourceAsStream(RESOURCE)) {
            if (in == null) {
                throw new IllegalStateException(RESOURCE + " not found on the classpath");
            }
            Properties properties = new Properties();
            properties.load(in);
            applyOverride(properties, System.getProperty(URL_PROPERTY), System.getenv(URL_ENV));
            return fromProperties(properties);
        } catch (IOException e) {
            throw new IllegalStateException("Could not read " + RESOURCE, e);
        }
    }

    /** System property first, then environment variable; blank values are ignored. */
    static void applyOverride(Properties p, String systemProperty, String env) {
        if (systemProperty != null && !systemProperty.isBlank()) {
            p.setProperty(URL_PROPERTY, systemProperty);
        } else if (env != null && !env.isBlank()) {
            p.setProperty(URL_PROPERTY, env);
        }
    }

    public static ClientConfig fromProperties(Properties p) {
        String url = p.getProperty(URL_PROPERTY);
        if (url == null || url.isBlank()) {
            throw new IllegalArgumentException("Missing required property 'central.ws.url' in " + RESOURCE);
        }
        return new ClientConfig(URI.create(url.trim()));
    }
}
