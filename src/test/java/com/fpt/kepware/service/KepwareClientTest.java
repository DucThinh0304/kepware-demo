package com.fpt.kepware.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.*;
import static org.springframework.test.web.client.response.MockRestResponseCreators.*;

import java.io.IOException;
import java.util.Map;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fpt.kepware.config.KepwareRetryProperties;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientResponseException;

class KepwareClientTest {

    private static final String DEVICE = "/project/channels/{channel}/devices/{device}";

    private MockRestServiceServer server;
    private KepwareClient client;

    @BeforeEach
    void setUp() {
        RestClient.Builder builder = RestClient.builder().baseUrl("http://kepware");
        server = MockRestServiceServer.bindTo(builder).build();
        client = new KepwareClient(builder.build(), new ObjectMapper(), new KepwareRetryProperties(3, 5, 2.0, 20));
    }

    @Test
    void createPostsToCollectionThenReadsTheNewItem() {
        server.expect(requestTo("http://kepware/project/channels/Ch1/devices"))
                .andExpect(method(HttpMethod.POST))
                .andExpect(jsonPath("$['common.ALLTYPES_NAME']").value("Dev1"))
                .andRespond(withSuccess());
        server.expect(requestTo("http://kepware/project/channels/Ch1/devices/Dev1"))
                .andRespond(withSuccess("{\"common.ALLTYPES_NAME\":\"Dev1\"}", MediaType.APPLICATION_JSON));

        Object created = client.create(DEVICE, client.newBody("Dev1"), "Ch1");

        assertThat(created).isEqualTo(Map.of("common.ALLTYPES_NAME", "Dev1"));
        server.verify();
    }

    @Test
    void updateSendsProjectIdAndReadsRenamedItemWhenConnectionDrops() {
        server.expect(requestTo("http://kepware/project/channels/Ch1/devices/Old"))
                .andRespond(withSuccess("{\"PROJECT_ID\":12345678901}", MediaType.APPLICATION_JSON));
        server.expect(requestTo("http://kepware/project/channels/Ch1/devices/Old"))
                .andExpect(method(HttpMethod.PUT))
                .andExpect(jsonPath("$.PROJECT_ID").value(12345678901L))
                .andRespond(withException(new IOException("connection reset")));
        server.expect(requestTo("http://kepware/project/channels/Ch1/devices/New"))
                .andRespond(withSuccess("{}", MediaType.APPLICATION_JSON));

        client.update(DEVICE, client.newBody("New"), "Ch1", "Old");

        server.verify();
    }

    @Test
    void deleteSucceedsWhenConnectionDropsButItemIsGone() {
        server.expect(requestTo("http://kepware/project/channels/Ch1/devices/Dev1"))
                .andExpect(method(HttpMethod.DELETE))
                .andRespond(withException(new IOException("connection reset")));
        server.expect(requestTo("http://kepware/project/channels/Ch1/devices/Dev1"))
                .andRespond(withResourceNotFound());

        client.delete(DEVICE, "Ch1", "Dev1");

        server.verify();
    }

    @Test
    void retriesTransientSocketDropsAnd5xxResponses() {
        server.expect(requestTo("http://kepware/project/channels/Ch1/devices/Dev1"))
                .andExpect(method(HttpMethod.GET))
                .andRespond(withException(new IOException("connection reset")));
        server.expect(requestTo("http://kepware/project/channels/Ch1/devices/Dev1"))
                .andExpect(method(HttpMethod.GET))
                .andRespond(withStatus(HttpStatus.SERVICE_UNAVAILABLE));
        server.expect(requestTo("http://kepware/project/channels/Ch1/devices/Dev1"))
                .andExpect(method(HttpMethod.GET))
                .andRespond(withSuccess("{\"common.ALLTYPES_NAME\":\"Dev1\"}", MediaType.APPLICATION_JSON));

        Object result = client.get(DEVICE, "Ch1", "Dev1");

        assertThat(result).isEqualTo(Map.of("common.ALLTYPES_NAME", "Dev1"));
        server.verify();
    }

    @Test
    void neverRetries4xxClientErrors() {
        server.expect(requestTo("http://kepware/project/channels/Ch1/devices/Missing"))
                .andExpect(method(HttpMethod.GET))
                .andRespond(withResourceNotFound());

        assertThatThrownBy(() -> client.get(DEVICE, "Ch1", "Missing"))
                .isInstanceOf(RestClientResponseException.class)
                .extracting(e -> ((RestClientResponseException) e).getStatusCode().value())
                .isEqualTo(404);

        server.verify();
    }

    @Test
    void deleteRetriesOn503AndSucceedsWhenFollowUpAttemptReturns404() {
        server.expect(requestTo("http://kepware/project/channels/Ch1/devices/Dev1"))
                .andExpect(method(HttpMethod.DELETE))
                .andRespond(withStatus(HttpStatus.SERVICE_UNAVAILABLE));
        server.expect(requestTo("http://kepware/project/channels/Ch1/devices/Dev1"))
                .andExpect(method(HttpMethod.DELETE))
                .andRespond(withResourceNotFound());

        client.delete(DEVICE, "Ch1", "Dev1");

        server.verify();
    }
}
