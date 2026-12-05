package az.cbar.flink.config;

import az.cbar.flink.util.ArgsParser;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Loads application.yml: the file given by --config, otherwise the one bundled in the jar.
 * ${NAME:default} placeholders are replaced by environment variables before parsing.
 */
public final class ConfigLoader {

    private static final String BUNDLED = "application.yml";
    private static final Pattern PLACEHOLDER = Pattern.compile("\\$\\{([A-Za-z0-9_]+)(?::([^}]*))?}");

    private static final YAMLMapper MAPPER = YAMLMapper.builder()
            .propertyNamingStrategy(PropertyNamingStrategies.KEBAB_CASE)
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .build();

    private ConfigLoader() {
    }

    public static JobConfig load(String[] args) {
        return load(args, System.getenv());
    }

    static JobConfig load(String[] args, Map<String, String> env) {
        String externalFile = ArgsParser.parse(args).get("config");
        String yaml = externalFile != null ? readFile(Path.of(externalFile)) : readBundled();
        try {
            return MAPPER.readValue(resolvePlaceholders(yaml, env), JobConfig.class);
        } catch (IOException e) {
            throw new IllegalStateException("Invalid job configuration", e);
        }
    }

    static String resolvePlaceholders(String text, Map<String, String> env) {
        Matcher matcher = PLACEHOLDER.matcher(text);
        StringBuilder result = new StringBuilder();
        while (matcher.find()) {
            String value = env.get(matcher.group(1));
            if (value == null) {
                value = matcher.group(2) == null ? "" : matcher.group(2);
            }
            matcher.appendReplacement(result, Matcher.quoteReplacement(value));
        }
        matcher.appendTail(result);
        return result.toString();
    }

    private static String readBundled() {
        try (InputStream in = ConfigLoader.class.getClassLoader().getResourceAsStream(BUNDLED)) {
            if (in == null) {
                throw new IllegalStateException(BUNDLED + " not found in the job jar");
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static String readFile(Path path) {
        try {
            return Files.readString(path, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot read config file " + path, e);
        }
    }
}
