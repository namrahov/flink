package az.cbar.flinklab.controller;

import az.cbar.flinklab.model.SyncResult;
import az.cbar.flinklab.service.DbToKafkaSyncService;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/sync")
public class SyncController {

    private final DbToKafkaSyncService syncService;

    public SyncController(DbToKafkaSyncService syncService) {
        this.syncService = syncService;
    }

    /**
     * Sends users and orders changed since the last run from PostgreSQL to Kafka right now
     * (the same work the scheduler does every app.sync.fixed-delay-ms).
     */
    @PostMapping
    public SyncResult syncNow() {
        return syncService.syncAll();
    }
}
