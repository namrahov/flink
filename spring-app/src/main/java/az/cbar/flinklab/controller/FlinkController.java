package az.cbar.flinklab.controller;

import az.cbar.flinklab.model.VertexBackpressure;
import az.cbar.flinklab.service.FlinkJobService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/**
 * Read-only view of the Flink cluster. Starting, restoring, upgrading and savepoints are automatic
 * (FlinkJobService), so there is nothing to call by hand.
 */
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

    /** Back pressure per task of the running jobs (ok / low / high, busy and back-pressured share of time). */
    @GetMapping("/backpressure")
    public List<VertexBackpressure> backpressure() {
        return flinkJobService.backpressure();
    }
}
