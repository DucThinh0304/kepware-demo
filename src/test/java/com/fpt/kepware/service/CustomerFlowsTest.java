package com.fpt.kepware.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import com.fpt.kepware.config.OnboardingProperties;
import com.fpt.kepware.dto.GatewayProvisionRequest;
import com.fpt.kepware.dto.GatewayProvisionResult;
import com.fpt.kepware.dto.IotItemRequest;
import com.fpt.kepware.dto.MqttClientRequest;
import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.repository.OnboardedDeviceRepository;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.web.client.HttpClientErrorException;

/** Gateway provisioning, export-by-tag and the hand-written SQL guard. */
class CustomerFlowsTest {

    private static final String DEV = "/project/channels/{channel}/devices/{device}";

    @Test
    void provisionExpandsDeviceToNestedTagsAndSkipsExistingItems() {
        KepwareClient kepware = mock(KepwareClient.class);
        IotGatewayService gateway = mock(IotGatewayService.class);
        OnboardedDeviceRepository repo = mock(OnboardedDeviceRepository.class);
        when(repo.findBySerialNumberIgnoreCase(any())).thenReturn(Optional.empty());

        when(kepware.get(DEV + "/tags", "Ch", "Dev")).thenReturn(List.of(named("Root")));
        when(kepware.get(DEV + "/tag_groups", "Ch", "Dev")).thenReturn(List.of(named("G")));
        when(kepware.get(DEV + "/tag_groups/{g2}/tags", "Ch", "Dev", "G")).thenReturn(List.of(named("A")));
        when(kepware.get(DEV + "/tag_groups/{g2}/tag_groups", "Ch", "Dev", "G")).thenReturn(List.of(named("Sub")));
        when(kepware.get(DEV + "/tag_groups/{g2}/tag_groups/{g3}/tags", "Ch", "Dev", "G", "Sub"))
                .thenReturn(List.of(named("B")));
        when(kepware.get(DEV + "/tag_groups/{g2}/tag_groups/{g3}/tag_groups", "Ch", "Dev", "G", "Sub"))
                .thenReturn(List.of());

        when(gateway.getMqttClient("GW")).thenReturn(Map.of());
        when(gateway.getIotItems("mqtt_clients", "GW")).thenReturn(List.of(named("Ch_Dev_Root")));

        GatewayProvisioningService service = new GatewayProvisioningService(
                gateway, kepware, repo, OnboardingProperties.defaults());
        GatewayProvisionResult result = service.provision(new GatewayProvisionRequest(
                "GW", null, PublishMode.CYCLE, null,
                List.of("Ch.Dev", "nope"), List.of("Ch.Dev.G.A", "Other.Dev.T")), false);

        assertThat(result.existingItems()).containsExactly("Ch.Dev.Root");
        assertThat(result.createdItems()).containsExactly("Ch.Dev.G.A", "Ch.Dev.G.Sub.B", "Other.Dev.T");
        assertThat(result.errors()).containsOnlyKeys("nope");
        assertThat(result.topic()).isEqualTo("kepware/cycle");
        assertThat(result.agentCreated()).isFalse();
        verify(gateway, never()).createMqttClient(any());
        verify(gateway).createIotItem(eq("mqtt_clients"), eq("GW"),
                eq(new IotItemRequest("Ch.Dev.G.Sub.B", true, PublishMode.CYCLE, null, null)));
    }

    @Test
    void provisionCreatesAgentOnIngestedTopicAndDryRunCreatesNothing() {
        KepwareClient kepware = mock(KepwareClient.class);
        IotGatewayService gateway = mock(IotGatewayService.class);
        when(gateway.getMqttClient("GW")).thenThrow(HttpClientErrorException.create(
                HttpStatus.NOT_FOUND, "nf", null, new byte[0], StandardCharsets.UTF_8));
        GatewayProvisioningService service = new GatewayProvisioningService(
                gateway, kepware, mock(OnboardedDeviceRepository.class), OnboardingProperties.defaults());
        GatewayProvisionRequest request = new GatewayProvisionRequest(
                "GW", null, PublishMode.ON_CHANGE, null, null, List.of("Ch.Dev.T"));

        GatewayProvisionResult dry = service.provision(request, true);
        assertThat(dry.createdItems()).containsExactly("Ch.Dev.T");
        verify(gateway, never()).createMqttClient(any());
        verify(gateway, never()).createIotItem(any(), any(), any());

        service.provision(request, false);
        verify(gateway).createMqttClient(org.mockito.ArgumentMatchers.argThat(
                (MqttClientRequest r) -> r.topic().equals("kepware/onchange")));
    }

    @Test
    void selectTagsKeepsIdentityAndChosenTagsAndDropsRowsWithoutThem() {
        Map<String, Object> both = new HashMap<>(Map.of("time", "t1", "device", "D", "temp", 1.0, "rpm", 5));
        Map<String, Object> rpmOnly = new HashMap<>(Map.of("time", "t2", "device", "D", "rpm", 6));

        List<Map<String, Object>> out = CsvExportService.selectTags(List.of(both, rpmOnly), List.of("temp"));

        assertThat(out).hasSize(1);
        assertThat(out.get(0)).containsOnlyKeys("time", "device", "temp");
        assertThat(CsvExportService.selectTags(List.of(rpmOnly), null)).containsExactly(rpmOnly);
    }

    @Test
    void sqlGuardAllowsOneSelectOnly() {
        assertThat(SqlQueryService.requireSingleSelect("  select 1 ;; ")).isEqualTo("select 1");
        assertThat(SqlQueryService.requireSingleSelect("WITH a AS (SELECT 1) SELECT * FROM a"))
                .startsWith("WITH");
        assertThatThrownBy(() -> SqlQueryService.requireSingleSelect("DELETE FROM alert_events"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SqlQueryService.requireSingleSelect("SELECT 1; DROP TABLE x"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static Map<String, Object> named(String name) {
        return Map.of(KepwareClient.NAME, name);
    }
}
