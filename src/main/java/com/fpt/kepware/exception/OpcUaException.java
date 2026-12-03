package com.fpt.kepware.exception;

import org.springframework.http.HttpStatus;

/** Typed exception for OPC-UA client connectivity, node lookup, and read/write errors. */
public class OpcUaException extends RuntimeException {

    private final HttpStatus status;
    private final String errorCode;

    public OpcUaException(HttpStatus status, String errorCode, String message) {
        super(message);
        this.status = status;
        this.errorCode = errorCode;
    }

    public OpcUaException(HttpStatus status, String errorCode, String message, Throwable cause) {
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
}
