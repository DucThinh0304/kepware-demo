package com.fpt.kepware.repository;

import java.util.List;

import com.fpt.kepware.entity.AlertRuleEntity;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.JpaSpecificationExecutor;

public interface AlertRuleRepository
        extends JpaRepository<AlertRuleEntity, Long>, JpaSpecificationExecutor<AlertRuleEntity> {

    List<AlertRuleEntity> findByChannelNameAndAssetNameAndEnabledTrueOrderByIdAsc(
            String channelName, String assetName);

    boolean existsByChannelNameAndAssetNameAndNameIgnoreCase(
            String channelName, String assetName, String name);

    boolean existsByChannelNameAndAssetNameAndNameIgnoreCaseAndIdNot(
            String channelName, String assetName, String name, Long id);
}
