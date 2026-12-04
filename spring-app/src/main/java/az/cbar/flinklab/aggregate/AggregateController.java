package az.cbar.flinklab.aggregate;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/aggregates")
public class AggregateController {

    private final AggregateListener listener;

    public AggregateController(AggregateListener listener) {
        this.listener = listener;
    }

    @GetMapping
    public List<AccountAggregate> latest(@RequestParam(defaultValue = "50") int limit,
                                         @RequestParam(defaultValue = "false") boolean suspiciousOnly) {
        return listener.latest(limit, suspiciousOnly);
    }
}
