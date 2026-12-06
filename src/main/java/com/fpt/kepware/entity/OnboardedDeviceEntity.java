package com.fpt.kepware.entity;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.dto.onboarding.OnboardedDeviceStatus;

import jakarta.persistence.CascadeType;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.FetchType;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.OneToMany;
import jakarta.persistence.OrderBy;
import jakarta.persistence.Table;

/**
 * Persisted business-to-Kepware mapping for a client-onboarded device.
 * Enforces a strict 1:1 mapping where {@code kepware_channel} is unique per device
 * (derived from {@code serial_number}).
 */
@Entity
@Table(
        name = "onboarded_devices",
        indexes = {
                @Index(name = "idx_onboarded_devices_channel_device", columnList = "kepware_channel, kepware_device"),
                @Index(name = "idx_onboarded_devices_type", columnList = "device_type")
        }
)
public class OnboardedDeviceEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "serial_number", nullable = false, unique = true, length = 120)
    private String serialNumber;

    @Column(name = "device_type", nullable = false, length = 120)
    private String deviceType;

    @Column(name = "device_name", nullable = false, length = 150)
    private String deviceName;

    @Column(name = "device_address", length = 150)
    private String deviceAddress;

    @Enumerated(EnumType.STRING)
    @Column(name = "publish_mode", nullable = false, length = 20)
    private PublishMode publishMode;

    @Column(name = "kepware_channel", nullable = false, unique = true, length = 120)
    private String kepwareChannel;

    @Column(name = "kepware_device", nullable = false, length = 150)
    private String kepwareDevice;

    @Column(name = "kepware_tag_group", nullable = false, length = 120)
    private String kepwareTagGroup;

    @Column(name = "kepware_driver", nullable = false, length = 150)
    private String kepwareDriver;

    @Column(name = "kepware_mqtt_agent", nullable = false, length = 120)
    private String kepwareMqttAgent;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 20)
    private OnboardedDeviceStatus status;

    @Column(name = "last_error", columnDefinition = "TEXT")
    private String lastError;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    @OneToMany(mappedBy = "device", cascade = CascadeType.ALL, orphanRemoval = true, fetch = FetchType.EAGER)
    @OrderBy("id ASC")
    private List<OnboardedMonitorEntity> monitors = new ArrayList<>();

    public void addMonitor(OnboardedMonitorEntity monitor) {
        monitor.setDevice(this);
        this.monitors.add(monitor);
    }

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public String getSerialNumber() {
        return serialNumber;
    }

    public void setSerialNumber(String serialNumber) {
        this.serialNumber = serialNumber;
    }

    public String getDeviceType() {
        return deviceType;
    }

    public void setDeviceType(String deviceType) {
        this.deviceType = deviceType;
    }

    public String getDeviceName() {
        return deviceName;
    }

    public void setDeviceName(String deviceName) {
        this.deviceName = deviceName;
    }

    public String getDeviceAddress() {
        return deviceAddress;
    }

    public void setDeviceAddress(String deviceAddress) {
        this.deviceAddress = deviceAddress;
    }

    public PublishMode getPublishMode() {
        return publishMode;
    }

    public void setPublishMode(PublishMode publishMode) {
        this.publishMode = publishMode;
    }

    public String getKepwareChannel() {
        return kepwareChannel;
    }

    public void setKepwareChannel(String kepwareChannel) {
        this.kepwareChannel = kepwareChannel;
    }

    public String getKepwareDevice() {
        return kepwareDevice;
    }

    public void setKepwareDevice(String kepwareDevice) {
        this.kepwareDevice = kepwareDevice;
    }

    public String getKepwareTagGroup() {
        return kepwareTagGroup;
    }

    public void setKepwareTagGroup(String kepwareTagGroup) {
        this.kepwareTagGroup = kepwareTagGroup;
    }

    public String getKepwareDriver() {
        return kepwareDriver;
    }

    public void setKepwareDriver(String kepwareDriver) {
        this.kepwareDriver = kepwareDriver;
    }

    public String getKepwareMqttAgent() {
        return kepwareMqttAgent;
    }

    public void setKepwareMqttAgent(String kepwareMqttAgent) {
        this.kepwareMqttAgent = kepwareMqttAgent;
    }

    public OnboardedDeviceStatus getStatus() {
        return status;
    }

    public void setStatus(OnboardedDeviceStatus status) {
        this.status = status;
    }

    public String getLastError() {
        return lastError;
    }

    public void setLastError(String lastError) {
        this.lastError = lastError;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public void setCreatedAt(Instant createdAt) {
        this.createdAt = createdAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }

    public void setUpdatedAt(Instant updatedAt) {
        this.updatedAt = updatedAt;
    }

    public List<OnboardedMonitorEntity> getMonitors() {
        return monitors;
    }

    public void setMonitors(List<OnboardedMonitorEntity> monitors) {
        this.monitors = monitors;
    }
}
