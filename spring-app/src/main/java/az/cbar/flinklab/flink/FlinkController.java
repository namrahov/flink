package az.cbar.flinklab.flink;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/flink")
public class FlinkController {

    private final FlinkRestClient flink;
    private final FlinkJobDeployer deployer;

    public FlinkController(FlinkRestClient flink, FlinkJobDeployer deployer) {
        this.flink = flink;
        this.deployer = deployer;
    }

    @GetMapping("/overview")
    public Map<String, Object> overview() {
        return flink.overview();
    }

    @GetMapping("/jobs")
    public List<Map<String, Object>> jobs() {
        return flink.jobs();
    }

    @PostMapping("/deploy")
    public FlinkJobDeployer.DeployResult deploy() {
        return deployer.deploy();
    }

    @DeleteMapping("/jobs/{jobId}")
    public ResponseEntity<Void> cancel(@PathVariable String jobId) {
        flink.cancelJob(jobId);
        return ResponseEntity.accepted().build();
    }
}
