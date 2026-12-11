package com.fpt.kepware.repository;

import java.util.List;

import com.fpt.kepware.entity.ExternalMqttOutboxEntity;

import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ExternalMqttOutboxRepository extends JpaRepository<ExternalMqttOutboxEntity, Long> {

    List<ExternalMqttOutboxEntity> findByStatusOrderByIdAsc(String status, Pageable pageable);

    long countByStatus(String status);
}
