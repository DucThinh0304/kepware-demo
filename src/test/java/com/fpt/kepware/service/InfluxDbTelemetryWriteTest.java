package com.fpt.kepware.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.net.http.HttpHeaders;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import com.fpt.kepware.config.InfluxDbProperties;
import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.service.InfluxDbTelemetryService.SnapshotRow;
import com.fpt.kepware.service.KepwarePayloadParser.DeviceKey;
import com.influxdb.v3.client.InfluxDBApiHttpException;
import com.influxdb.v3.client.InfluxDBClient;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class InfluxDbTelemetryWriteTest {

    @TempDir
    Path tmp;

    private final InfluxDBClient client = mock(InfluxDBClient.class);
    private InfluxDbTelemetryService service;

    private InfluxDbTelemetryService service(int maxMessages, long flushMs) {
        InfluxDbProperties props = new InfluxDbProperties(true, "http://x", "t", "db", "device_telemetry",
                new InfluxDbProperties.Batch(true, 1000, maxMessages, flushMs, 100),
                tmp.resolve("dlq/telemetry.lp").toString());
        service = new InfluxDbTelemetryService(props, client);
        return service;
    }

    @AfterEach
    void tearDown() {
        if (service != null) {
            service.close();
        }
    }

    private static List<SnapshotRow> row(String device) {
        return List.of(new SnapshotRow(new DeviceKey("Ch", device), Map.of("temp", 1.0), 1_700_000_000_000L, null));
    }

    private static InfluxDBApiHttpException http(int status) {
        return new InfluxDBApiHttpException("HTTP " + status, HttpHeaders.of(Map.of(), (a, b) -> true), status);
    }

    @Test
    void messagesAreBatchedIntoOneRequestAndAckedOnlyAfterWrite() throws Exception {
        CountDownLatch acked = new CountDownLatch(3);
        InfluxDbTelemetryService s = service(3, 60_000);
        s.writeSnapshots(PublishMode.CYCLE, row("D1"), acked::countDown);
        s.writeSnapshots(PublishMode.CYCLE, List.of(), acked::countDown); // no rows, still acked in order
        s.writeSnapshots(PublishMode.ON_CHANGE, row("D2"), acked::countDown);

        assertThat(acked.await(2, TimeUnit.SECONDS)).isTrue();
        verify(client, times(1)).writePoints(anyList());
        assertThat(s.getCycleWrites()).isEqualTo(1);
        assertThat(s.getOnChangeWrites()).isEqualTo(1);
    }

    @Test
    void outageIsRetriedAndAckWaitsForSuccess() throws Exception {
        doThrow(http(503)).doThrow(new RuntimeException("connection refused")).doAnswer(i -> null)
                .when(client).writePoints(anyList());
        CountDownLatch acked = new CountDownLatch(1);
        InfluxDbTelemetryService s = service(1, 1);
        s.writeSnapshots(PublishMode.CYCLE, row("D1"), acked::countDown);

        assertThat(acked.await(5, TimeUnit.SECONDS)).isTrue(); // backoff 0.5 s + 1 s
        verify(client, times(3)).writePoints(anyList());
        assertThat(s.getCycleWrites()).isEqualTo(1);
        assertThat(s.getDeadLetteredWrites()).isZero();
    }

    @Test
    void invalidDataGoesToDeadLetterFileThenIsAcked() throws Exception {
        doThrow(http(400)).when(client).writePoints(anyList());
        CountDownLatch acked = new CountDownLatch(1);
        InfluxDbTelemetryService s = service(1, 1);
        s.writeSnapshots(PublishMode.CYCLE, row("D1"), acked::countDown);

        assertThat(acked.await(2, TimeUnit.SECONDS)).isTrue();
        verify(client, times(1)).writePoints(anyList()); // not retried: it can never succeed
        assertThat(s.getDeadLetteredWrites()).isEqualTo(1);
        assertThat(Files.readAllLines(tmp.resolve("dlq/telemetry.lp")))
                .singleElement().asString()
                .startsWith("device_telemetry,channel=Ch,device=D1,publish_mode=CYCLE temp=1.0 ");
    }

    @Test
    void authErrorIsRetriedNotDeadLettered() {
        assertThat(InfluxDbTelemetryService.isRejectedData(http(401))).isFalse();
        assertThat(InfluxDbTelemetryService.isRejectedData(http(429))).isFalse();
        assertThat(InfluxDbTelemetryService.isRejectedData(http(500))).isFalse();
        assertThat(InfluxDbTelemetryService.isRejectedData(http(400))).isTrue();
        assertThat(InfluxDbTelemetryService.isRejectedData(new RuntimeException(http(422)))).isTrue();
    }

    @Test
    void shutdownDuringOutageLeavesMessageUnacked() throws Exception {
        doThrow(http(503)).when(client).writePoints(anyList());
        CountDownLatch acked = new CountDownLatch(1);
        InfluxDbTelemetryService s = service(1, 1);
        s.writeSnapshots(PublishMode.CYCLE, row("D1"), acked::countDown);
        Thread.sleep(100);

        s.close();
        service = null;
        assertThat(acked.getCount()).isEqualTo(1); // broker will redeliver it
    }

    @Test
    void disabledInfluxAcksImmediately() {
        InfluxDbTelemetryService disabled = new InfluxDbTelemetryService(
                new InfluxDbProperties(false, "http://x", "", "db", "t", null, null));
        CountDownLatch acked = new CountDownLatch(1);
        disabled.writeSnapshots(PublishMode.CYCLE, row("D1"), acked::countDown);
        assertThat(acked.getCount()).isZero();
    }

    @Test
    void normalizeRowOmitsNullTagFieldsAndNullOptionalMetadataWhilePreservingZeroAndFalse() {
        Map<String, Object> raw = new LinkedHashMap<>();
        raw.put("time", 1_700_000_000_000L);
        raw.put("channel", "Ch");
        raw.put("device", "D1");
        raw.put("publish_mode", "CYCLE");
        raw.put("serial_number", "SN-01");
        raw.put("device_type", null);
        raw.put("device_name", null);
        raw.put("deleted_device_tag", null);
        raw.put("temp", 0.0);
        raw.put("running", false);

        Map<String, Object> normalized = InfluxDbTelemetryService.normalizeRow(raw);

        assertThat(normalized)
                .containsEntry("channel", "Ch")
                .containsEntry("device", "D1")
                .containsEntry("publish_mode", "CYCLE")
                .containsEntry("serial_number", "SN-01")
                .containsEntry("temp", 0.0)
                .containsEntry("running", false)
                .doesNotContainKey("device_type")
                .doesNotContainKey("device_name")
                .doesNotContainKey("deleted_device_tag");
    }
}
