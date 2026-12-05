package az.cbar.flinklab.util;

import java.util.Locale;

public final class TextFileUtils {

    private TextFileUtils() {
    }

    public static boolean isTxt(String fileName) {
        return fileName != null && fileName.toLowerCase(Locale.ROOT).endsWith(".txt");
    }

    /** Keeps only safe characters so an uploaded name cannot escape the target directory ("../x.txt"). */
    public static String safeFileName(String fileName) {
        String name = fileName.replace('\\', '/');
        name = name.substring(name.lastIndexOf('/') + 1);
        return name.replaceAll("[^A-Za-z0-9._-]", "_");
    }
}
