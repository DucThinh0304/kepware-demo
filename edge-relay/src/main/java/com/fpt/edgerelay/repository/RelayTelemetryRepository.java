package com.fpt.edgerelay.repository;

import java.time.Instant;
import java.util.List;

import com.fpt.edgerelay.entity.RelayTelemetryEntity;

import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.transaction.annotation.Transactional;

public interface RelayTelemetryRepository extends JpaRepository<RelayTelemetryEntity, Long> {

    List<RelayTelemetryEntity> findByIdGreaterThanOrderByIdAsc(Long id, Pageable pageable);

    List<RelayTelemetryEntity> findByDbInsertTimeGreaterThanEqualOrderByIdAsc(Instant fromInsertTime, Pageable pageable);

    List<RelayTelemetryEntity> findByChannelAndDeviceAndEventTimestampBetweenOrderByEventTimestampAsc(
            String channel, String device, Instant start, Instant stop);

    long countByIdGreaterThan(Long id);

    @Transactional
    long deleteByDbInsertTimeBefore(Instant cutoff);
}
