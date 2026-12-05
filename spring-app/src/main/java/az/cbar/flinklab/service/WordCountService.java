package az.cbar.flinklab.service;

import az.cbar.flinklab.model.WordCount;
import az.cbar.flinklab.model.WordCountResult;
import az.cbar.flinklab.util.WordTokenizer;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.CloseableIterator;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Classic Flink WordCount on an embedded (local) Flink mini-cluster inside the Spring JVM.
 * print() writes every (word, count) pair to this application's console (IntelliJ Run window).
 */
@Service
public class WordCountService {

    private static final String JOB_NAME = "word-count";

    private final Configuration flinkConfig = new Configuration();

    public WordCountService() throws IOException {
        // A job without jars/classpaths makes the mini-cluster load classes with the JVM system class loader.
        // Under `java -jar` (Spring Boot fat jar) the libraries live in BOOT-INF/lib and are invisible to it
        // (ClassNotFoundException: SimpleUdfStreamOperatorFactory). One empty classpath entry makes Flink build a
        // user-code class loader whose parent is the loader that loaded Flink itself, i.e. Spring Boot's.
        Path emptyDir = Files.createTempDirectory("flink-wordcount-classpath");
        emptyDir.toFile().deleteOnExit();
        flinkConfig.set(PipelineOptions.CLASSPATHS, List.of(emptyDir.toUri().toURL().toString()));
    }

    public WordCountResult count(String fileName, List<String> lines) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(flinkConfig);
        // BATCH: the input is finite, so sum() emits one final count per word instead of every intermediate update.
        env.setRuntimeMode(RuntimeExecutionMode.BATCH);
        env.setParallelism(2);

        DataStream<Tuple2<String, Integer>> counts = env
                .fromData(lines)
                .name("lines-of-" + fileName)
                .flatMap(new WordTokenizer())
                .name("tokenize")
                .keyBy(pair -> pair.f0)
                .sum(1)
                .name("sum");

        // Flink prints "word-count> (word,count)" lines to stdout.
        counts.print(JOB_NAME);

        // Runs the job (print sink included) and also brings the results back for the HTTP response.
        List<WordCount> words = new ArrayList<>();
        try (CloseableIterator<Tuple2<String, Integer>> it = counts.executeAndCollect(JOB_NAME + ": " + fileName)) {
            it.forEachRemaining(pair -> words.add(new WordCount(pair.f0, pair.f1)));
        }
        words.sort(Comparator.comparingInt(WordCount::count).reversed().thenComparing(WordCount::word));

        long totalWords = words.stream().mapToLong(WordCount::count).sum();
        return new WordCountResult(fileName, lines.size(), totalWords, words.size(), words);
    }
}
