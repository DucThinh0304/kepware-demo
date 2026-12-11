package com.fpt.edgerelay.entity;

import java.time.Instant;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;

/** Durable 7-30 day staging/history table in relay_db. */
@Entity
@Table(
        name = "relay_telemetry_outbox",
        indexes = {
                @Index(name = "idx_relay_outbox_insert_time", columnList = "db_insert_time"),
                @Index(name = "idx_relay_outbox_device_event_time", columnList = "channel, device, event_timestamp")
        }
)
public class RelayTelemetryEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "db_insert_time", nullable = false)
    private Instant dbInsertTime;

    @Column(name = "event_timestamp", nullable = false)
    private Instant eventTimestamp;

    @Column(name = "channel", nullable = false, length = 120)
    private String channel;

    @Column(name = "device", nullable = false, length = 150)
    private String device;

    @Column(name = "publish_mode", nullable = false, length = 20)
    private String publishMode;

    @Column(name = "payload_json", nullable = false, columnDefinition = "TEXT")
    private String payloadJson;

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public Instant getDbInsertTime() {
        return dbInsertTime;
    }

    public void setDbInsertTime(Instant dbInsertTime) {
        this.dbInsertTime = dbInsertTime;
    }

    public Instant getEventTimestamp() {
        return eventTimestamp;
    }

    public void setEventTimestamp(Instant eventTimestamp) {
        this.eventTimestamp = eventTimestamp;
    }

    public String getChannel() {
        return channel;
    }

    public void setChannel(String channel) {
        this.channel = channel;
    }

    public String getDevice() {
        return device;
    }

    public void setDevice(String device) {
        this.device = device;
    }

    public String getPublishMode() {
        return publishMode;
    }

    public void setPublishMode(String publishMode) {
        this.publishMode = publishMode;
    }

    public String getPayloadJson() {
        return payloadJson;
    }

    public void setPayloadJson(String payloadJson) {
        this.payloadJson = payloadJson;
    }
}
