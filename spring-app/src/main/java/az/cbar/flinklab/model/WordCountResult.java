package az.cbar.flinklab.model;

import java.util.List;

public record WordCountResult(String fileName, int lines, long totalWords, int uniqueWords, List<WordCount> words) {
}
