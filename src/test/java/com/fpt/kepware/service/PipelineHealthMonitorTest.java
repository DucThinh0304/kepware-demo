package com.fpt.kepware.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;

import com.fpt.kepware.config.DataLoggerProperties;
import com.fpt.kepware.service.KepwarePayloadParser.DeviceKey;
import com.fpt.kepware.service.KepwarePayloadParser.TagReading;
import com.fpt.kepware.service.PipelineHealthMonitor.PathName;
import com.fpt.kepware.service.PipelineHealthMonitor.PathState;
import com.fpt.kepware.service.PipelineHealthMonitor.SeqSummary;

import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.ResultSetExtractor;

class PipelineHealthMonitorTest {

    @Test
    @SuppressWarnings("unchecked")
    void tracksLiveLandingIngestStatesAndSeqResets() {
        DataLoggerProperties props = DataLoggerProperties.defaults();
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        DeviceSnapshotCache liveCache = new DeviceSnapshotCache();
        DeviceSnapshotCache ingestCache = new DeviceSnapshotCache();

        PipelineHealthMonitor monitor = new PipelineHealthMonitor(props, jdbc, liveCache, ingestCache);
        Instant t0 = Instant.parse("2026-12-15T11:00:00Z");
        monitor.setClock(Clock.fixed(t0, ZoneOffset.UTC));

        // 1. MQTT disconnect/reconnect updates LIVE state
        monitor.onMqttDisconnected("MQTT_CONNECTION_LOST");
        assertThat(monitor.getPathState(PathName.LIVE)).isEqualTo(PathState.DOWN);
        monitor.onMqttConnected();
        assertThat(monitor.getPathState(PathName.LIVE)).isEqualTo(PathState.HEALTHY);

        // 2. Draining backlog transitions INGEST DRAINING -> HEALTHY
        monitor.onIngestSuccess(5, 500L, Map.of("DEMO01.DEMO01", 50L),
                Map.of("DEMO01.DEMO01", new SeqSummary(46L, 50L, 5L)));
        assertThat(monitor.getPathState(PathName.INGEST)).isEqualTo(PathState.DRAINING);

        // Steady inflow (a few pending rows every second) is not a backlog: no DRAINING flip-flop.
        monitor.onIngestSuccess(24, 24L, Map.of("DEMO01.DEMO01", 55L), Map.of());
        monitor.onIngestSuccess(24, 24L, Map.of("DEMO01.DEMO01", 56L), Map.of());
        assertThat(monitor.getPathState(PathName.INGEST)).isEqualTo(PathState.HEALTHY);
        monitor.onIngestSuccess(5, 500L, Map.of("DEMO01.DEMO01", 57L), Map.of());
        assertThat(monitor.getPathState(PathName.INGEST)).isEqualTo(PathState.DRAINING);

        monitor.onIngestSuccess(10, 0L, Map.of("DEMO01.DEMO01", 60L),
                Map.of("DEMO01.DEMO01", new SeqSummary(51L, 60L, 10L)));
        assertThat(monitor.getPathState(PathName.INGEST)).isEqualTo(PathState.HEALTHY);

        // 3. Seq drop triggers SEQ_RESET without throwing and updates lastIngestedSeq
        monitor.onIngestSuccess(1, 0L, Map.of("DEMO01.DEMO01", 1L), Map.of());
        assertThat((Map<String, Long>) monitor.getStatus().get("lastIngestedSeq"))
                .containsEntry("DEMO01.DEMO01", 1L);

        // 4. Live moving while landing is stale triggers LANDING -> BACKING_UP
        when(jdbc.queryForObject(anyString(), eq(Long.class))).thenReturn(0L);
        when(jdbc.query(anyString(), any(ResultSetExtractor.class)))
                .thenReturn(t0.minusSeconds(30));
        monitor.checkLandingAndEmitStatus(); // records initial lastLandingInsertedAt = t0 - 30s

        liveCache.mergeAndGetTransition(
                new DeviceKey("DEMO01", "DEMO01"),
                List.of(new TagReading("seq", 100.0, true, t0.toEpochMilli())),
                t0.toEpochMilli());
        monitor.setClock(Clock.fixed(t0.plusSeconds(30), ZoneOffset.UTC));
        monitor.checkLandingAndEmitStatus();
        assertThat(monitor.getPathState(PathName.LANDING)).isEqualTo(PathState.BACKING_UP);

        // 5. PostgreSQL failure marks LANDING BACKING_UP and INGEST DOWN
        when(jdbc.queryForObject(anyString(), eq(Long.class)))
                .thenThrow(new DataAccessResourceFailureException("PG down"));
        monitor.checkLandingAndEmitStatus();
        assertThat(monitor.getPathState(PathName.LANDING)).isEqualTo(PathState.BACKING_UP);
        assertThat(monitor.getPathState(PathName.INGEST)).isEqualTo(PathState.DOWN);
    }
}
