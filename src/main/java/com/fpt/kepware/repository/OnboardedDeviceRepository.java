package com.fpt.kepware.repository;

import java.util.List;
import java.util.Optional;

import com.fpt.kepware.entity.OnboardedDeviceEntity;

import org.springframework.data.jpa.repository.JpaRepository;

public interface OnboardedDeviceRepository extends JpaRepository<OnboardedDeviceEntity, Long> {

    Optional<OnboardedDeviceEntity> findBySerialNumberIgnoreCase(String serialNumber);

    Optional<OnboardedDeviceEntity> findByKepwareChannel(String kepwareChannel);

    Optional<OnboardedDeviceEntity> findByKepwareChannelAndKepwareDevice(String kepwareChannel, String kepwareDevice);

    List<OnboardedDeviceEntity> findAllByOrderByUpdatedAtDesc();
}
