package az.cbar.flinklab.controller;

import az.cbar.flinklab.model.AccountAggregate;
import az.cbar.flinklab.service.AggregateService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/aggregates")
public class AggregateController {

    private final AggregateService aggregateService;

    public AggregateController(AggregateService aggregateService) {
        this.aggregateService = aggregateService;
    }

    @GetMapping
    public List<AccountAggregate> latest(@RequestParam(defaultValue = "50") int limit,
                                         @RequestParam(defaultValue = "false") boolean suspiciousOnly) {
        return aggregateService.latest(limit, suspiciousOnly);
    }
}
