package com.fpt.edgerelay.entity;

import java.time.Instant;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "relay_cursors")
public class RelayCursorEntity {

    @Id
    @Column(name = "cursor_name", nullable = false, length = 80)
    private String cursorName;

    @Column(name = "last_pub_id", nullable = false)
    private long lastPubId;

    @Column(name = "last_pub_time", nullable = false)
    private Instant lastPubTime;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    public String getCursorName() {
        return cursorName;
    }

    public void setCursorName(String cursorName) {
        this.cursorName = cursorName;
    }

    public long getLastPubId() {
        return lastPubId;
    }

    public void setLastPubId(long lastPubId) {
        this.lastPubId = lastPubId;
    }

    public Instant getLastPubTime() {
        return lastPubTime;
    }

    public void setLastPubTime(Instant lastPubTime) {
        this.lastPubTime = lastPubTime;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }

    public void setUpdatedAt(Instant updatedAt) {
        this.updatedAt = updatedAt;
    }
}
