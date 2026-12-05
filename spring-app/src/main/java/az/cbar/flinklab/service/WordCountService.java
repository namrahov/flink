package az.cbar.flinklab.service;

import az.cbar.flinklab.config.AppProperties;
import az.cbar.flinklab.model.WordCountJobResult;
import az.cbar.flinklab.util.TextFileUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.multipart.MultipartFile;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * Word count on the Docker Flink cluster: saves the uploaded file into the directory shared with the Flink
 * containers, submits WordCountJob and waits for it. The job print()s "(word,count)" lines to the TaskManager
 * stdout, readable in Flink UI -> Task Managers -> Stdout.
 */
@Service
public class WordCountService {

    private static final Logger log = LoggerFactory.getLogger(WordCountService.class);
    private static final Set<String> TERMINAL_STATES = Set.of("FINISHED", "FAILED", "CANCELED");

    private final FlinkJobService flinkJobService;
    private final AppProperties.WordCount props;

    public WordCountService(FlinkJobService flinkJobService, AppProperties props) {
        this.flinkJobService = flinkJobService;
        this.props = props.wordCount();
    }

    public WordCountJobResult count(MultipartFile file, String fileName) throws IOException, InterruptedException {
        String storedName = UUID.randomUUID() + "-" + TextFileUtils.safeFileName(fileName);
        Path hostFile = resolveHostDir().resolve(storedName);
        file.transferTo(hostFile);

        String containerFile = props.containerDir() + "/" + storedName;
        String jobId = flinkJobService.submit(props.entryClass(),
                List.of("--input", containerFile, "--label", fileName), props.parallelism());
        log.info("Word count job {} submitted for {} ({})", jobId, fileName, containerFile);

        String state = waitForTerminalState(jobId);
        if ("FINISHED".equals(state)) {
            Files.deleteIfExists(hostFile);
        } else {
            log.warn("Word count job {} is {}; input kept at {}", jobId, state, hostFile);
        }

        List<String> stdoutUrls = flinkJobService.taskManagerIds().stream()
                .map(id -> flinkJobService.uiUrl() + "/#/task-manager/" + id + "/stdout")
                .toList();
        return new WordCountJobResult(fileName, jobId, state, stdoutUrls);
    }

    private String waitForTerminalState(String jobId) throws InterruptedException {
        Instant deadline = Instant.now().plus(Duration.ofSeconds(props.waitSeconds()));
        String state = flinkJobService.jobState(jobId);
        while (!TERMINAL_STATES.contains(state) && Instant.now().isBefore(deadline)) {
            Thread.sleep(500);
            state = flinkJobService.jobState(jobId);
        }
        return state;
    }

    /** IntelliJ may start the app from the project root or from the spring-app module directory. */
    private Path resolveHostDir() throws IOException {
        Path configured = Path.of(props.hostDir());
        for (Path candidate : List.of(configured, Path.of("..").resolve(configured))) {
            // The "docker" folder (parent of data/wordcount's parent) tells us we are at the project root.
            Path dockerDir = candidate.getParent().getParent();
            if (Files.isDirectory(dockerDir)) {
                return Files.createDirectories(candidate).toAbsolutePath().normalize();
            }
        }
        throw new IllegalStateException("Cannot find " + configured + " from " + Path.of("").toAbsolutePath());
    }
}
