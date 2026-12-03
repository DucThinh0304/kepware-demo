package com.fpt.kepware.dto;

import java.time.Instant;
import java.util.Map;

import com.fasterxml.jackson.annotation.JsonInclude;

/** Consistent structured error response returned by {@link com.fpt.kepware.exception.GlobalExceptionHandler}. */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record ApiError(
        Instant timestamp,
        int status,
        String errorCode,
        String message,
        String path,
        String correlationId,
        Map<String, Object> details
) {
}
