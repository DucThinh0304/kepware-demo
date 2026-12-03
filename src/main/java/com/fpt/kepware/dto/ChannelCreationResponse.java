package com.fpt.kepware.dto;

public record ChannelCreationResponse(
        String message,
        String channelName,
        Object channel
) {
}