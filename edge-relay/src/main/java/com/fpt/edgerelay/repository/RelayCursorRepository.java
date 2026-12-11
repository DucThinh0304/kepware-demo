package com.fpt.edgerelay.repository;

import com.fpt.edgerelay.entity.RelayCursorEntity;

import org.springframework.data.jpa.repository.JpaRepository;

public interface RelayCursorRepository extends JpaRepository<RelayCursorEntity, String> {
}
