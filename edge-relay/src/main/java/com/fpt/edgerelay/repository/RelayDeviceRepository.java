package com.fpt.edgerelay.repository;

import java.util.List;

import com.fpt.edgerelay.entity.RelayDeviceEntity;

import org.springframework.data.jpa.repository.JpaRepository;

public interface RelayDeviceRepository extends JpaRepository<RelayDeviceEntity, String> {

    List<RelayDeviceEntity> findByEnabledTrueOrderBySerialNumberAsc();
}
