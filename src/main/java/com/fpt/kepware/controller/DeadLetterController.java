package com.fpt.kepware.controller;

import java.util.Map;

import com.fpt.kepware.service.DeadLetterService;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** Inspects and replays telemetry/alert dead-letter files and alert outboxes. */
@RestController
@RequestMapping("/api/dlq")
public class DeadLetterController {

    private final DeadLetterService deadLetterService;

    public DeadLetterController(DeadLetterService deadLetterService) {
        this.deadLetterService = deadLetterService;
    }

    @GetMapping("/status")
    public Map<String, Object> status(@RequestParam(defaultValue = "20") int limit) {
        return deadLetterService.inspectStatus(limit);
    }

    @PostMapping("/replay/telemetry")
    public Map<String, Object> replayTelemetry() {
        return deadLetterService.replayTelemetryLp();
    }

    @PostMapping("/replay/alerts")
    public Map<String, Object> replayAlerts() {
        return deadLetterService.replayAlerts();
    }
}
