package com.fpt.kepware.controller;

import java.util.List;

import com.fpt.kepware.dto.alert.AlertRuleRequest;
import com.fpt.kepware.dto.alert.AlertRuleResponse;
import com.fpt.kepware.dto.alert.AlertSeverity;
import com.fpt.kepware.dto.alert.RuleEvaluateRequest;
import com.fpt.kepware.dto.alert.RuleEvaluateResponse;
import com.fpt.kepware.dto.alert.RuleValidateRequest;
import com.fpt.kepware.dto.alert.RuleValidateResponse;
import com.fpt.kepware.service.alert.AlertRuleService;

import jakarta.validation.Valid;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

/**
 * REST CRUD, validation, and dry-run evaluation endpoints for multi-condition & MVEL asset alert rules.
 */
@RestController
@RequestMapping("/api/alert-rules")
public class AlertRuleController {

    private final AlertRuleService alertRuleService;

    public AlertRuleController(AlertRuleService alertRuleService) {
        this.alertRuleService = alertRuleService;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public AlertRuleResponse createRule(@Valid @RequestBody AlertRuleRequest request) {
        return alertRuleService.createRule(request);
    }

    @GetMapping
    public List<AlertRuleResponse> listRules(
            @RequestParam(required = false) String channelName,
            @RequestParam(required = false) String assetName,
            @RequestParam(required = false) Boolean enabled,
            @RequestParam(required = false) AlertSeverity severity) {
        return alertRuleService.listRules(channelName, assetName, enabled, severity);
    }

    @GetMapping("/{id}")
    public AlertRuleResponse getRule(@PathVariable Long id) {
        return alertRuleService.getRule(id);
    }

    @PutMapping("/{id}")
    public AlertRuleResponse updateRule(
            @PathVariable Long id,
            @Valid @RequestBody AlertRuleRequest request) {
        return alertRuleService.updateRule(id, request);
    }

    @DeleteMapping("/{id}")
    public ResponseEntity<Void> deleteRule(@PathVariable Long id) {
        alertRuleService.deleteRule(id);
        return ResponseEntity.noContent().build();
    }

    @PatchMapping("/{id}/enable")
    public AlertRuleResponse enableRule(@PathVariable Long id) {
        return alertRuleService.setRuleEnabled(id, true);
    }

    @PatchMapping("/{id}/disable")
    public AlertRuleResponse disableRule(@PathVariable Long id) {
        return alertRuleService.setRuleEnabled(id, false);
    }

    /**
     * Validates a structured condition tree or raw MVEL expression and returns the transpiled MVEL
     * expression and detected signal names without persisting anything.
     */
    @PostMapping("/validate")
    public RuleValidateResponse validateRule(@Valid @RequestBody RuleValidateRequest request) {
        return alertRuleService.validateRule(request);
    }

    /**
     * Dry-runs a persisted rule against sample signal values (or the asset's current live snapshot
     * in DeviceSnapshotCache if request body / signals are omitted).
     */
    @PostMapping("/{id}/evaluate")
    public RuleEvaluateResponse evaluateRule(
            @PathVariable Long id,
            @RequestBody(required = false) RuleEvaluateRequest request) {
        return alertRuleService.evaluateRuleDryRun(id, request);
    }
}
