package com.fpt.kepware.exception;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.NoSuchElementException;

import com.fpt.kepware.config.CorrelationIdFilter;
import com.fpt.kepware.dto.ApiError;

import jakarta.servlet.http.HttpServletRequest;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.validation.FieldError;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClientResponseException;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    @ExceptionHandler({
            IllegalArgumentException.class,
            MissingServletRequestParameterException.class,
            HttpMessageNotReadableException.class,
            MethodArgumentTypeMismatchException.class})
    public ResponseEntity<ApiError> handleInvalidRequest(Exception e, HttpServletRequest request) {
        log.atWarn()
                .addKeyValue("event", "api_invalid_request")
                .addKeyValue("path", pathOf(request))
                .addKeyValue("error", e.getMessage())
                .log("Invalid request received");
        return build(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", e.getMessage(), request, null);
    }

    @ExceptionHandler(NoSuchElementException.class)
    public ResponseEntity<ApiError> handleNotFound(NoSuchElementException e, HttpServletRequest request) {
        log.atWarn()
                .addKeyValue("event", "api_resource_not_found")
                .addKeyValue("path", pathOf(request))
                .addKeyValue("error", e.getMessage())
                .log("Requested resource not found");
        return build(HttpStatus.NOT_FOUND, "NOT_FOUND", e.getMessage(), request, null);
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ApiError> handleInvalidBody(MethodArgumentNotValidException e, HttpServletRequest request) {
        Map<String, Object> fieldErrors = new LinkedHashMap<>();
        for (FieldError fieldError : e.getBindingResult().getFieldErrors()) {
            fieldErrors.put(fieldError.getField(), fieldError.getDefaultMessage());
        }
        log.atWarn()
                .addKeyValue("event", "api_validation_failed")
                .addKeyValue("path", pathOf(request))
                .addKeyValue("fieldCount", fieldErrors.size())
                .log("Request body validation failed");
        return build(HttpStatus.BAD_REQUEST, "VALIDATION_FAILED",
                "Request validation failed", request, Map.of("fields", fieldErrors));
    }

    /** Maps upstream Kepware Config API HTTP statuses to accurate client/gateway HTTP statuses. */
    @ExceptionHandler(RestClientResponseException.class)
    public ResponseEntity<ApiError> handleKepwareResponse(RestClientResponseException e, HttpServletRequest request) {
        int upstream = e.getStatusCode().value();
        HttpStatus mappedStatus;
        String errorCode;
        String message;

        switch (upstream) {
            case 404 -> {
                mappedStatus = HttpStatus.NOT_FOUND;
                errorCode = "KEPWARE_NOT_FOUND";
                message = "Requested resource was not found in Kepware";
            }
            case 400 -> {
                mappedStatus = HttpStatus.BAD_REQUEST;
                errorCode = "KEPWARE_BAD_REQUEST";
                message = "Kepware rejected the request payload";
            }
            case 409 -> {
                mappedStatus = HttpStatus.CONFLICT;
                errorCode = "KEPWARE_CONFLICT";
                message = "Resource conflict in Kepware";
            }
            case 401, 403 -> {
                mappedStatus = HttpStatus.BAD_GATEWAY;
                errorCode = "KEPWARE_AUTH_ERROR";
                message = "Authentication or authorization with Kepware failed";
            }
            default -> {
                mappedStatus = upstream >= 500 ? HttpStatus.SERVICE_UNAVAILABLE : HttpStatus.BAD_GATEWAY;
                errorCode = "KEPWARE_UPSTREAM_ERROR";
                message = "Kepware returned an unexpected HTTP error (" + upstream + ")";
            }
        }

        Map<String, Object> details = new LinkedHashMap<>();
        details.put("kepwareStatus", upstream);
        String body = e.getResponseBodyAsString();
        if (body != null && !body.isBlank()) {
            details.put("kepwareBody", body);
        }

        if (mappedStatus.is5xxServerError()) {
            log.atError()
                    .addKeyValue("event", "kepware_upstream_error")
                    .addKeyValue("kepwareStatus", upstream)
                    .addKeyValue("path", pathOf(request))
                    .log("Kepware upstream error");
        } else {
            log.atWarn()
                    .addKeyValue("event", "kepware_client_error")
                    .addKeyValue("kepwareStatus", upstream)
                    .addKeyValue("path", pathOf(request))
                    .log("Kepware returned client error");
        }

        return build(mappedStatus, errorCode, message, request, details);
    }

    /** Kepware could not be reached after retries -> 503 Service Unavailable. */
    @ExceptionHandler(ResourceAccessException.class)
    public ResponseEntity<ApiError> handleKepwareConnection(ResourceAccessException e, HttpServletRequest request) {
        log.atError()
                .addKeyValue("event", "kepware_unreachable")
                .addKeyValue("path", pathOf(request))
                .addKeyValue("error", e.getMessage())
                .log("Unable to reach Kepware Configuration API");
        return build(HttpStatus.SERVICE_UNAVAILABLE, "KEPWARE_UNAVAILABLE",
                "Unable to communicate with Kepware Configuration API",
                request, Map.of("reason", e.getMessage()));
    }

    @ExceptionHandler(AlertRuleException.class)
    public ResponseEntity<ApiError> handleAlertRuleError(AlertRuleException e, HttpServletRequest request) {
        if (e.getStatus().is5xxServerError()) {
            log.atError()
                    .addKeyValue("event", "alert_rule_error")
                    .addKeyValue("errorCode", e.getErrorCode())
                    .addKeyValue("path", pathOf(request))
                    .addKeyValue("error", e.getMessage())
                    .log("Alert rule operation failed");
        } else {
            log.atWarn()
                    .addKeyValue("event", "alert_rule_client_error")
                    .addKeyValue("errorCode", e.getErrorCode())
                    .addKeyValue("path", pathOf(request))
                    .addKeyValue("error", e.getMessage())
                    .log("Alert rule client error");
        }
        return build(e.getStatus(), e.getErrorCode(), e.getMessage(), request, null);
    }

    @ExceptionHandler(OpcUaException.class)
    public ResponseEntity<ApiError> handleOpcUaError(OpcUaException e, HttpServletRequest request) {
        if (e.getStatus().is5xxServerError()) {
            log.atError()
                    .addKeyValue("event", "opcua_error")
                    .addKeyValue("errorCode", e.getErrorCode())
                    .addKeyValue("path", pathOf(request))
                    .addKeyValue("error", e.getMessage())
                    .log("OPC-UA operation failed");
        } else {
            log.atWarn()
                    .addKeyValue("event", "opcua_client_error")
                    .addKeyValue("errorCode", e.getErrorCode())
                    .addKeyValue("path", pathOf(request))
                    .addKeyValue("error", e.getMessage())
                    .log("OPC-UA client error");
        }
        return build(e.getStatus(), e.getErrorCode(), e.getMessage(), request, null);
    }

    @ExceptionHandler(IllegalStateException.class)
    public ResponseEntity<ApiError> handleIllegalState(IllegalStateException e, HttpServletRequest request) {
        log.atError()
                .addKeyValue("event", "service_state_error")
                .addKeyValue("path", pathOf(request))
                .addKeyValue("error", e.getMessage())
                .log("Service unavailable or invalid state");
        return build(HttpStatus.SERVICE_UNAVAILABLE, "SERVICE_UNAVAILABLE", e.getMessage(), request, null);
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ApiError> handleUnexpectedError(Exception e, HttpServletRequest request) {
        log.atError()
                .addKeyValue("event", "unexpected_error")
                .addKeyValue("path", pathOf(request))
                .setCause(e)
                .log("Unhandled exception");
        return build(HttpStatus.INTERNAL_SERVER_ERROR, "INTERNAL_ERROR",
                e.getMessage() != null ? e.getMessage() : "An unexpected internal error occurred",
                request, null);
    }

    private static ResponseEntity<ApiError> build(
            HttpStatus status,
            String errorCode,
            String message,
            HttpServletRequest request,
            Map<String, Object> details) {
        ApiError error = new ApiError(
                Instant.now(),
                status.value(),
                errorCode,
                message,
                pathOf(request),
                MDC.get(CorrelationIdFilter.MDC_CORRELATION_ID),
                details);
        return ResponseEntity.status(status).body(error);
    }

    private static String pathOf(HttpServletRequest request) {
        return request != null ? request.getRequestURI() : null;
    }
}
