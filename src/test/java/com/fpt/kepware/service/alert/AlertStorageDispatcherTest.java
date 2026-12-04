package com.fpt.kepware.service.alert;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fpt.kepware.config.AlertProperties;
import com.fpt.kepware.dto.alert.AcknowledgeAlertRequest;
import com.fpt.kepware.dto.alert.AlertRule;
import com.fpt.kepware.dto.alert.AlertSeverity;
import com.fpt.kepware.dto.alert.AlertStatus;
import com.fpt.kepware.dto.alert.RuleType;
import com.fpt.kepware.entity.AlertEventEntity;
import com.fpt.kepware.exception.AlertRuleException;
import com.fpt.kepware.repository.AlertEventRepository;
import com.fpt.kepware.service.alert.InfluxDbAlertStorageService.AlertPointPayload;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class AlertStorageDispatcherTest {

    private AlertEventRepository repository;
    private InfluxDbAlertStorageService influxStorage;
    private ObjectMapper mapper;
    private AlertRule sampleRule;

    @BeforeEach
    void setUp() {
        repository = mock(AlertEventRepository.class);
        influxStorage = mock(InfluxDbAlertStorageService.class);
        mapper = new ObjectMapper();

        sampleRule = new AlertRule(
                42L,
                "HighTemp",
                null,
                "DemoChannel",
                "Device1",
                RuleType.MVEL,
                AlertSeverity.CRITICAL,
                null,
                "Tag01_Temperature > 80.0",
                Set.of("Tag01_Temperature"),
                null,
                0,
                true,
                true,
                Instant.parse("2026-12-03T00:00:00Z"),
                Instant.parse("2026-12-03T00:00:00Z"),
                "rules.csv");
    }

    @Test
    void dualStorageFansOutToBothPostgresAndInfluxOnTriggerAndResolve() {
        AlertProperties props = new AlertProperties(true, false, new AlertProperties.Storage(true, true, "asset_alerts"));
        AlertStorageDispatcher dispatcher = new AlertStorageDispatcher(props, repository, influxStorage, mapper);

        when(repository.save(any(AlertEventEntity.class))).thenAnswer(inv -> {
            AlertEventEntity e = inv.getArgument(0);
            e.setId(101L);
            return e;
        });

        Instant triggeredAt = Instant.parse("2026-12-03T10:00:00Z");
        Long id = dispatcher.recordTriggeredAlert(
                sampleRule, "ON_CHANGE", "Temp high", Map.of("Tag01_Temperature", 92.0), triggeredAt);

        assertThat(id).isEqualTo(101L);
        assertThat(dispatcher.getPostgresWrites()).isEqualTo(1);

        ArgumentCaptor<AlertPointPayload> influxCaptor = ArgumentCaptor.forClass(AlertPointPayload.class);
        verify(influxStorage).writeAlert(influxCaptor.capture());
        assertThat(influxCaptor.getValue().status()).isEqualTo(AlertStatus.OPEN);
        assertThat(influxCaptor.getValue().ruleId()).isEqualTo(42L);

        // Auto-resolve fans out to both sinks
        AlertEventEntity openAlert = new AlertEventEntity();
        openAlert.setId(101L);
        openAlert.setStatus(AlertStatus.OPEN);
        when(repository.findByRuleIdAndChannelNameAndAssetNameAndStatusInOrderByTriggeredAtDesc(
                42L, "DemoChannel", "Device1", List.of(AlertStatus.OPEN, AlertStatus.ACKNOWLEDGED)))
                .thenReturn(List.of(openAlert));

        Instant resolvedAt = Instant.parse("2026-12-03T10:05:00Z");
        dispatcher.recordResolvedAlert(sampleRule, "CYCLE", Map.of("Tag01_Temperature", 60.0), resolvedAt);

        assertThat(openAlert.getStatus()).isEqualTo(AlertStatus.RESOLVED);
        assertThat(openAlert.getResolvedAt()).isEqualTo(resolvedAt);
        verify(repository).saveAll(List.of(openAlert));

        ArgumentCaptor<AlertPointPayload> resolveCaptor = ArgumentCaptor.forClass(AlertPointPayload.class);
        verify(influxStorage, org.mockito.Mockito.times(2)).writeAlert(resolveCaptor.capture());
        assertThat(resolveCaptor.getAllValues().get(1).status()).isEqualTo(AlertStatus.RESOLVED);
    }

    @Test
    void respectsIndependentStorageToggles() {
        // Influx-only mode
        AlertProperties influxOnly = new AlertProperties(true, false, new AlertProperties.Storage(false, true, "asset_alerts"));
        AlertStorageDispatcher influxDispatcher = new AlertStorageDispatcher(influxOnly, repository, influxStorage, mapper);

        Long id = influxDispatcher.recordTriggeredAlert(
                sampleRule, "CYCLE", "Temp high", Map.of("Tag01_Temperature", 90.0), Instant.now());
        assertThat(id).isNull();
        verify(repository, never()).save(any());
        verify(influxStorage).writeAlert(any());

        // Postgres-only mode
        AlertEventRepository pgRepo = mock(AlertEventRepository.class);
        InfluxDbAlertStorageService pgInflux = mock(InfluxDbAlertStorageService.class);
        when(pgRepo.save(any(AlertEventEntity.class))).thenAnswer(inv -> {
            AlertEventEntity e = inv.getArgument(0);
            e.setId(202L);
            return e;
        });

        AlertProperties pgOnly = new AlertProperties(true, false, new AlertProperties.Storage(true, false, "asset_alerts"));
        AlertStorageDispatcher pgDispatcher = new AlertStorageDispatcher(pgOnly, pgRepo, pgInflux, mapper);

        assertThat(pgDispatcher.recordTriggeredAlert(
                sampleRule, "CYCLE", "Temp high", Map.of("Tag01_Temperature", 90.0), Instant.now())).isEqualTo(202L);
        verify(pgInflux, never()).writeAlert(any());
    }

    @Test
    void postgresFailureIsFaultIsolatedAndStillWritesToInflux() {
        AlertProperties props = new AlertProperties(true, false, new AlertProperties.Storage(true, true, "asset_alerts"));
        AlertStorageDispatcher dispatcher = new AlertStorageDispatcher(props, repository, influxStorage, mapper);

        when(repository.save(any())).thenThrow(new RuntimeException("DB connection lost"));

        Long id = dispatcher.recordTriggeredAlert(
                sampleRule, "ON_CHANGE", "Temp high", Map.of("Tag01_Temperature", 95.0), Instant.now());

        assertThat(id).isNull();
        assertThat(dispatcher.getPostgresFailures()).isEqualTo(1);
        verify(influxStorage).writeAlert(any());
    }

    @Test
    void rejectsAcknowledgingAlreadyResolvedAlert() {
        AlertProperties props = new AlertProperties(true, false, new AlertProperties.Storage(true, false, "asset_alerts"));
        AlertStorageDispatcher dispatcher = new AlertStorageDispatcher(props, repository, influxStorage, mapper);

        AlertEventEntity resolved = new AlertEventEntity();
        resolved.setId(55L);
        resolved.setStatus(AlertStatus.RESOLVED);
        when(repository.findById(55L)).thenReturn(Optional.of(resolved));

        assertThatThrownBy(() -> dispatcher.acknowledgeAlert(55L, new AcknowledgeAlertRequest("ops", "note")))
                .isInstanceOf(AlertRuleException.class)
                .extracting(e -> ((AlertRuleException) e).getErrorCode())
                .isEqualTo("ALERT_RULE_CONFLICT");
    }
}
