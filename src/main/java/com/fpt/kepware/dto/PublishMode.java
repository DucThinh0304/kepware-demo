package com.fpt.kepware.dto;

/**
 * How IoT Gateway publishes data.
 * On an MQTT client: CYCLE = publish every publishRateMs, ON_CHANGE = publish only changed values.
 * On an IoT item: CYCLE = send the value on every scan, ON_CHANGE = send only when it changes.
 */
public enum PublishMode {
    CYCLE,
    ON_CHANGE
}
