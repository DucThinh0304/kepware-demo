package com.fpt.kepware.exception;

import org.springframework.http.HttpStatus;

/**
 * Domain exception for alert rule validation, compilation, lookup, and evaluation errors.
 */
public class AlertRuleException extends RuntimeException {

    private final HttpStatus status;
    private final String errorCode;

    public AlertRuleException(HttpStatus status, String errorCode, String message) {
        super(message);
        this.status = status;
        this.errorCode = errorCode;
    }

    public AlertRuleException(HttpStatus status, String errorCode, String message, Throwable cause) {
        super(message, cause);
        this.status = status;
        this.errorCode = errorCode;
    }

    public HttpStatus getStatus() {
        return status;
    }

    public String getErrorCode() {
        return errorCode;
    }

    public static AlertRuleException notFound(String message) {
        return new AlertRuleException(HttpStatus.NOT_FOUND, "ALERT_RULE_NOT_FOUND", message);
    }

    public static AlertRuleException alertNotFound(String message) {
        return new AlertRuleException(HttpStatus.NOT_FOUND, "ALERT_NOT_FOUND", message);
    }

    public static AlertRuleException conflict(String message) {
        return new AlertRuleException(HttpStatus.CONFLICT, "ALERT_RULE_CONFLICT", message);
    }

    public static AlertRuleException invalidExpression(String message, Throwable cause) {
        return new AlertRuleException(HttpStatus.BAD_REQUEST, "INVALID_MVEL_EXPRESSION", message, cause);
    }

    public static AlertRuleException invalidExpression(String message) {
        return new AlertRuleException(HttpStatus.BAD_REQUEST, "INVALID_MVEL_EXPRESSION", message);
    }

    public static AlertRuleException unsafeExpression(String message) {
        return new AlertRuleException(HttpStatus.BAD_REQUEST, "UNSAFE_MVEL_EXPRESSION", message);
    }

    public static AlertRuleException invalidCondition(String message) {
        return new AlertRuleException(HttpStatus.BAD_REQUEST, "INVALID_RULE_CONDITION", message);
    }
}
