package com.fpt.kepware.service.alert;

/**
 * Application event published when an alert rule is created, updated, toggled, or deleted
 * so the real-time evaluation engine can reset cached rule state without circular dependencies.
 */
public record AlertRuleChangedEvent(Long ruleId, boolean resetActiveState) {
}
