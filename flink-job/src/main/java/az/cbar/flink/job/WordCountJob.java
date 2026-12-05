package az.cbar.flink.job;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * Batch WordCount on the Flink cluster: reads a text file, counts every word and print()s "(word,count)" pairs.
 * print() goes to the TaskManager's stdout: Flink UI -> Task Managers -> (task manager) -> Stdout.
 *
 * <p>Arguments: --input /opt/flink/data/wordcount/file.txt [--label original-name.txt]
 * The input path must be visible to both JobManager and TaskManager (shared volume in docker-compose.yml).
 */
public class WordCountJob {

    public static void main(String[] args) throws Exception {
        Map<String, String> params = PaymentAggregationJob.parseArgs(args);
        String input = params.get("input");
        if (input == null) {
            throw new IllegalArgumentException("Missing --input <path to text file>");
        }
        String label = params.getOrDefault("label", new Path(input).getName());

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // BATCH: the file is finite, so sum() emits one final count per word instead of every intermediate update.
        env.setRuntimeMode(RuntimeExecutionMode.BATCH);

        FileSource<String> source = FileSource
                .forRecordStreamFormat(new TextLineInputFormat(), new Path(input))
                .build();

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "file-" + label)
                .flatMap(new Tokenizer())
                .name("tokenize")
                .keyBy(pair -> pair.f0)
                .sum(1)
                .name("sum")
                .print("word-count " + label)
                .name("stdout");

        env.execute("word-count: " + label);
    }

    /** Splits a line into lower-case words; any non-letter (digits, punctuation, spaces) is a separator. */
    static class Tokenizer implements FlatMapFunction<String, Tuple2<String, Integer>> {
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
}
