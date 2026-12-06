package com.fpt.kepware.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import com.fpt.kepware.config.CacheConfig;
import com.fpt.kepware.config.CacheProperties;
import com.fpt.kepware.config.CorrelationIdFilter;
import com.fpt.kepware.dto.ApiError;
import com.fpt.kepware.exception.GlobalExceptionHandler;
import com.fpt.kepware.exception.OpcUaException;

import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClientResponseException;

class CacheAndErrorHandlingTest {

    @Configuration
    @Import(CacheConfig.class)
    static class CacheTestContext {
        @Bean
        CacheProperties cacheProperties() {
            return new CacheProperties(60, 500);
        }

        @Bean
        KepwareClient kepwareClient() {
            return mock(KepwareClient.class);
        }

        @Bean
        ChannelService channelService(KepwareClient kepware) {
            return new ChannelService(kepware);
        }

        @Bean
        DeviceService deviceService(KepwareClient kepware) {
            return new DeviceService(kepware);
        }
    }

    @Test
    void caffeineCachesMetadataReadsAndCascadesEvictionsOnDelete() {
        try (AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext(CacheTestContext.class)) {
            KepwareClient kepware = ctx.getBean(KepwareClient.class);
            ChannelService channels = ctx.getBean(ChannelService.class);
            DeviceService devices = ctx.getBean(DeviceService.class);

            when(kepware.list("/project/channels/{channel}")).thenReturn(List.of(Map.of("name", "DemoChannel")));
            when(kepware.list("/project/channels/{channel}/devices/{device}", "DemoChannel"))
                    .thenReturn(List.of(Map.of("name", "Device1")));

            // Repeated reads hit Caffeine cache after the first call
            assertThat(channels.getChannels()).isEqualTo(List.of(Map.of("name", "DemoChannel")));
            assertThat(channels.getChannels()).isEqualTo(List.of(Map.of("name", "DemoChannel")));
            assertThat(devices.getDevices("DemoChannel")).isEqualTo(List.of(Map.of("name", "Device1")));
            assertThat(devices.getDevices("DemoChannel")).isEqualTo(List.of(Map.of("name", "Device1")));

            verify(kepware, times(1)).list("/project/channels/{channel}");
            verify(kepware, times(1)).list("/project/channels/{channel}/devices/{device}", "DemoChannel");

            // Deleting a channel evicts both channels AND nested devices caches
            channels.deleteChannel("DemoChannel");
            channels.getChannels();
            devices.getDevices("DemoChannel");

            verify(kepware, times(2)).list("/project/channels/{channel}");
            verify(kepware, times(2)).list("/project/channels/{channel}/devices/{device}", "DemoChannel");
        }
    }

    @Test
    void globalExceptionHandlerMapsUpstreamStatusesAndIncludesCorrelationId() {
        GlobalExceptionHandler handler = new GlobalExceptionHandler();
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/api/channels/Missing");
        MDC.put(CorrelationIdFilter.MDC_CORRELATION_ID, "corr-123");
        try {
            RestClientResponseException notFound = new RestClientResponseException(
                    "Not Found", 404, "Not Found", HttpHeaders.EMPTY, "{\"message\":\"missing\"}".getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8);
            ResponseEntity<ApiError> r404 = handler.handleKepwareResponse(notFound, request);
            assertThat(r404.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
            assertThat(r404.getBody().errorCode()).isEqualTo("KEPWARE_NOT_FOUND");
            assertThat(r404.getBody().correlationId()).isEqualTo("corr-123");
            assertThat(r404.getBody().path()).isEqualTo("/api/channels/Missing");
            assertThat(r404.getBody().details()).containsEntry("kepwareStatus", 404);

            RestClientResponseException conflict = new RestClientResponseException(
                    "Conflict", 409, "Conflict", HttpHeaders.EMPTY, new byte[0], StandardCharsets.UTF_8);
            ResponseEntity<ApiError> r409 = handler.handleKepwareResponse(conflict, request);
            assertThat(r409.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
            assertThat(r409.getBody().errorCode()).isEqualTo("KEPWARE_CONFLICT");

            ResponseEntity<ApiError> r503 = handler.handleKepwareConnection(
                    new ResourceAccessException("Connection refused", new IOException("refused")), request);
            assertThat(r503.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
            assertThat(r503.getBody().errorCode()).isEqualTo("KEPWARE_UNAVAILABLE");

            ResponseEntity<ApiError> opcUa404 = handler.handleOpcUaError(
                    new OpcUaException(HttpStatus.NOT_FOUND, "OPCUA_NODE_NOT_FOUND", "Unknown node"), request);
            assertThat(opcUa404.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
            assertThat(opcUa404.getBody().errorCode()).isEqualTo("OPCUA_NODE_NOT_FOUND");
        } finally {
            MDC.clear();
        }
    }

    @Test
    void correlationIdFilterPropagatesAndCleansUpMdc() throws Exception {
        CorrelationIdFilter filter = new CorrelationIdFilter();

        // 1. Incoming X-Correlation-Id is preserved
        MockHttpServletRequest req1 = new MockHttpServletRequest("GET", "/api/channels");
        req1.addHeader(CorrelationIdFilter.CORRELATION_ID_HEADER, "req-abc-999");
        MockHttpServletResponse res1 = new MockHttpServletResponse();
        filter.doFilter(req1, res1, new MockFilterChain());

        assertThat(res1.getHeader(CorrelationIdFilter.CORRELATION_ID_HEADER)).isEqualTo("req-abc-999");
        assertThat(MDC.get(CorrelationIdFilter.MDC_CORRELATION_ID)).isNull();

        // 2. Missing header generates a UUID
        MockHttpServletRequest req2 = new MockHttpServletRequest("GET", "/api/channels");
        MockHttpServletResponse res2 = new MockHttpServletResponse();
        filter.doFilter(req2, res2, new MockFilterChain());

        assertThat(res2.getHeader(CorrelationIdFilter.CORRELATION_ID_HEADER)).isNotBlank();
        assertThat(MDC.get(CorrelationIdFilter.MDC_CORRELATION_ID)).isNull();

        // 3. Malicious / malformed headers (log forging, ANSI escapes, spaces, oversized) are replaced with a fresh UUID
        String[] unsafeIds = {
                "abc\r\n2026-12-06 INFO forged",
                "abc\nINFO forged",
                "\u001b[31mred",
                "id with spaces",
                "a".repeat(65)
        };
        for (String unsafe : unsafeIds) {
            MockHttpServletRequest req = new MockHttpServletRequest("GET", "/api/channels");
            req.addHeader(CorrelationIdFilter.CORRELATION_ID_HEADER, unsafe);
            MockHttpServletResponse res = new MockHttpServletResponse();
            filter.doFilter(req, res, new MockFilterChain());

            String echoed = res.getHeader(CorrelationIdFilter.CORRELATION_ID_HEADER);
            assertThat(echoed)
                    .isNotEqualTo(unsafe)
                    .matches("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$");
            assertThat(MDC.get(CorrelationIdFilter.MDC_CORRELATION_ID)).isNull();
        }
    }
}
