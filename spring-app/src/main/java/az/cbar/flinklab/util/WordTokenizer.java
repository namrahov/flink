package az.cbar.flinklab.util;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.util.Collector;

import java.util.Locale;
import java.util.regex.Pattern;

/**
 * Flink function: splits a line into lower-case words and emits (word, 1) for each.
 * Any non-letter (digits, punctuation, spaces) is a separator.
 */
public class WordTokenizer implements FlatMapFunction<String, Tuple2<String, Integer>> {

    private static final Pattern NON_LETTERS = Pattern.compile("[^\\p{L}]+");

    @Override
    public void flatMap(String line, Collector<Tuple2<String, Integer>> out) {
        for (String word : NON_LETTERS.split(line.toLowerCase(Locale.ROOT))) {
            if (!word.isEmpty()) {
                out.collect(Tuple2.of(word, 1));
            }
        }
    }
}
