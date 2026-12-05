package az.cbar.flinklab.controller;

import az.cbar.flinklab.model.DeployResult;
import az.cbar.flinklab.service.FlinkJobService;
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

    private final FlinkJobService flinkJobService;

    public FlinkController(FlinkJobService flinkJobService) {
        this.flinkJobService = flinkJobService;
    }

    @GetMapping("/overview")
    public Map<String, Object> overview() {
        return flinkJobService.overview();
    }

    @GetMapping("/jobs")
    public List<Map<String, Object>> jobs() {
        return flinkJobService.jobs();
    }

    /** Starts every long-running job (app.flink.jobs) that is not running yet. */
    @PostMapping("/deploy")
    public List<DeployResult> deploy() {
        return flinkJobService.deployAll();
    }

    @DeleteMapping("/jobs/{jobId}")
    public ResponseEntity<Void> cancel(@PathVariable String jobId) {
        flinkJobService.cancel(jobId);
        return ResponseEntity.accepted().build();
    }
}
