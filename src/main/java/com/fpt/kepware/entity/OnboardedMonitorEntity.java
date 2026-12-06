package com.fpt.kepware.entity;

import java.time.Instant;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.FetchType;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.ManyToOne;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;

/**
 * A single monitored metric provisioned as a Kepware tag + IoT Gateway item for an onboarded device.
 */
@Entity
@Table(
        name = "onboarded_monitors",
        uniqueConstraints = {
                @UniqueConstraint(name = "uk_onboarded_monitor_device_metric", columnNames = {"device_id", "metric_name"})
        }
)
public class OnboardedMonitorEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "device_id", nullable = false)
    private OnboardedDeviceEntity device;

    @Column(name = "metric_name", nullable = false, length = 120)
    private String metricName;

    @Column(name = "kepware_tag_name", nullable = false, length = 120)
    private String kepwareTagName;

    @Column(name = "kepware_address", nullable = false, length = 150)
    private String kepwareAddress;

    @Column(name = "kepware_iot_item_name", nullable = false, length = 255)
    private String kepwareIotItemName;

    @Column(name = "data_type")
    private Integer dataType;

    @Column(name = "scan_rate_ms")
    private Integer scanRateMs;

    @Column(name = "unit", length = 40)
    private String unit;

    @Column(name = "enabled", nullable = false)
    private boolean enabled = true;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public OnboardedDeviceEntity getDevice() {
        return device;
    }

    public void setDevice(OnboardedDeviceEntity device) {
        this.device = device;
    }

    public String getMetricName() {
        return metricName;
    }

    public void setMetricName(String metricName) {
        this.metricName = metricName;
    }

    public String getKepwareTagName() {
        return kepwareTagName;
    }

    public void setKepwareTagName(String kepwareTagName) {
        this.kepwareTagName = kepwareTagName;
    }

    public String getKepwareAddress() {
        return kepwareAddress;
    }

    public void setKepwareAddress(String kepwareAddress) {
        this.kepwareAddress = kepwareAddress;
    }

    public String getKepwareIotItemName() {
        return kepwareIotItemName;
    }

    public void setKepwareIotItemName(String kepwareIotItemName) {
        this.kepwareIotItemName = kepwareIotItemName;
    }

    public Integer getDataType() {
        return dataType;
    }

    public void setDataType(Integer dataType) {
        this.dataType = dataType;
    }

    public Integer getScanRateMs() {
        return scanRateMs;
    }

    public void setScanRateMs(Integer scanRateMs) {
        this.scanRateMs = scanRateMs;
    }

    public String getUnit() {
        return unit;
    }

    public void setUnit(String unit) {
        this.unit = unit;
    }

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public void setCreatedAt(Instant createdAt) {
        this.createdAt = createdAt;
    }
}
