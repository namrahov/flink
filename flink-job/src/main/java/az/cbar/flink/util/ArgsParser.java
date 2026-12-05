package az.cbar.flink.util;

import java.util.HashMap;
import java.util.Map;

public final class ArgsParser {

    private ArgsParser() {
    }

    /** "--key value" pairs, e.g. ["--input", "/data/a.txt"] -> {input=/data/a.txt}. */
    public static Map<String, String> parse(String[] args) {
        Map<String, String> result = new HashMap<>();
        for (int i = 0; i + 1 < args.length; i += 2) {
            result.put(args[i].replaceFirst("^--", ""), args[i + 1]);
        }
        return result;
    }
}
