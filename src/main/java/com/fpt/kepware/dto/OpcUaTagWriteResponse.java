package com.fpt.kepware.dto;

public record OpcUaTagWriteResponse(
        String nodeId,
        Object writtenValue,
        String dataType,
        String status,
        boolean good
) {
}
