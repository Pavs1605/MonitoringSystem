package com.monitoring.client;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.util.Properties;

/** Central D9: reads client.properties; the Central WebSocket URL is configurable. */
public record ClientConfig(URI centralUrl) {

    public static final String RESOURCE = "client.properties";

    public static ClientConfig loadFromClasspath() {
        try (InputStream in = ClientConfig.class.getClassLoader().getResourceAsStream(RESOURCE)) {
            if (in == null) {
                throw new IllegalStateException(RESOURCE + " not found on the classpath");
            }
            Properties properties = new Properties();
            properties.load(in);
            return fromProperties(properties);
        } catch (IOException e) {
            throw new IllegalStateException("Could not read " + RESOURCE, e);
        }
    }

    public static ClientConfig fromProperties(Properties p) {
        String url = p.getProperty("central.ws.url");
        if (url == null || url.isBlank()) {
            throw new IllegalArgumentException("Missing required property 'central.ws.url' in " + RESOURCE);
        }
        return new ClientConfig(URI.create(url.trim()));
    }
}
