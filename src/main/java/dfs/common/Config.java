package dfs.common;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

/**
 * Config from a .properties file and/or key=value arguments. Later arguments win, so you can
 * override one setting without editing the file:
 *
 *   java dfs.node.StorageNode config/node1.properties node.port=9005
 */
public final class Config {

    private final Properties properties = new Properties();

    public static Config fromArgs(String[] args) {
        Config config = new Config();
        for (String arg : args) {
            if (arg.endsWith(".properties")) {
                try (InputStream in = Files.newInputStream(Path.of(arg))) {
                    config.properties.load(in);
                } catch (IOException e) {
                    throw new IllegalArgumentException("cannot read config file: " + arg, e);
                }
            } else {
                int eq = arg.indexOf('=');
                if (eq < 0) {
                    throw new IllegalArgumentException("expected key=value or a .properties path: " + arg);
                }
                config.properties.setProperty(arg.substring(0, eq), arg.substring(eq + 1));
            }
        }
        return config;
    }

    public String get(String key) {
        String value = properties.getProperty(key);
        if (value == null) {
            throw new IllegalArgumentException("missing required config key: " + key);
        }
        return value.trim();
    }

    public String get(String key, String fallback) {
        String value = properties.getProperty(key);
        return value == null ? fallback : value.trim();
    }

    public int getInt(String key, int fallback) {
        return Integer.parseInt(get(key, String.valueOf(fallback)));
    }
}