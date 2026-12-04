package com.fpt.kepware.dto;

/**
 * Kepware IoT Gateway MQTT client publish format ({@code iot_gateway.AGENTTYPES_PUBLISH_FORMAT}).
 * <ul>
 *   <li>{@code NARROW} (0): Narrow Format — publishes only changed tags (buffered).</li>
 *   <li>{@code WIDE} (1): Wide Format — publishes every enabled tag in every publish cycle.</li>
 * </ul>
 */
public enum PublishFormat {
    NARROW,
    WIDE
}
