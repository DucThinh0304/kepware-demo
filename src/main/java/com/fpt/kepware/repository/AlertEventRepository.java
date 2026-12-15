package com.fpt.kepware.repository;

import java.time.Instant;
import java.util.Collection;
import java.util.List;

import com.fpt.kepware.dto.alert.AlertStatus;
import com.fpt.kepware.entity.AlertEventEntity;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.JpaSpecificationExecutor;

public interface AlertEventRepository
        extends JpaRepository<AlertEventEntity, Long>, JpaSpecificationExecutor<AlertEventEntity> {

    List<AlertEventEntity> findByRuleIdAndChannelNameAndAssetNameAndStatusInOrderByTriggeredAtDesc(
            Long ruleId, String channelName, String assetName, Collection<AlertStatus> statuses);

    List<AlertEventEntity> findByStatusIn(Collection<AlertStatus> statuses);

    boolean existsByRuleIdAndChannelNameAndAssetNameAndTriggeredAt(
            Long ruleId, String channelName, String assetName, Instant triggeredAt);
}
