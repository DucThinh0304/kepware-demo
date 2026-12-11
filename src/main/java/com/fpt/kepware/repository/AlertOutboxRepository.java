package com.fpt.kepware.repository;

import java.time.Instant;
import java.util.List;

import com.fpt.kepware.entity.AlertOutboxEntity;

import org.springframework.data.jpa.repository.JpaRepository;

public interface AlertOutboxRepository extends JpaRepository<AlertOutboxEntity, Long> {

    List<AlertOutboxEntity> findByStatusAndNextRetryAtLessThanEqualOrderByIdAsc(String status, Instant now);

    long countByStatus(String status);
}
