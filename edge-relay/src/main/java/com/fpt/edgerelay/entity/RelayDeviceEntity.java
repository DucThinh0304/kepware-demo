package com.fpt.edgerelay.entity;

import java.time.Instant;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

/** Devices registered on the standalone edge relay via REST sync from the main onboarding service. */
@Entity
@Table(name = "relay_devices")
public class RelayDeviceEntity {

    @Id
    @Column(name = "serial_number", nullable = false, length = 120)
    private String serialNumber;

    @Column(name = "channel", nullable = false, length = 120)
    private String channel;

    @Column(name = "device", nullable = false, length = 150)
    private String device;

    @Column(name = "tag_group", length = 120)
    private String tagGroup;

    @Column(name = "publish_mode", nullable = false, length = 20)
    private String publishMode;

    @Column(name = "tags_csv", nullable = false, columnDefinition = "TEXT")
    private String tagsCsv;

    @Column(name = "enabled", nullable = false)
    private boolean enabled = true;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    public String getSerialNumber() {
        return serialNumber;
    }

    public void setSerialNumber(String serialNumber) {
        this.serialNumber = serialNumber;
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

    public String getTagGroup() {
        return tagGroup;
    }

    public void setTagGroup(String tagGroup) {
        this.tagGroup = tagGroup;
    }

    public String getPublishMode() {
        return publishMode;
    }

    public void setPublishMode(String publishMode) {
        this.publishMode = publishMode;
    }

    public String getTagsCsv() {
        return tagsCsv;
    }

    public void setTagsCsv(String tagsCsv) {
        this.tagsCsv = tagsCsv;
    }

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }

    public void setUpdatedAt(Instant updatedAt) {
        this.updatedAt = updatedAt;
    }
}
