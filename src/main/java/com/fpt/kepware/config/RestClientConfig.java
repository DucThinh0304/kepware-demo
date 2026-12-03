package com.fpt.kepware.config;

import java.security.KeyManagementException;
import java.security.KeyStoreException;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;

import javax.net.ssl.SSLContext;

import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManager;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.client5.http.ssl.ClientTlsStrategyBuilder;
import org.apache.hc.client5.http.ssl.HostnameVerificationPolicy;
import org.apache.hc.client5.http.ssl.NoopHostnameVerifier;
import org.apache.hc.client5.http.ssl.TlsSocketStrategy;
import org.apache.hc.client5.http.ssl.TrustAllStrategy;
import org.apache.hc.core5.ssl.SSLContextBuilder;
import org.apache.hc.core5.util.Timeout;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.HttpComponentsClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;

@Configuration
public class RestClientConfig {

    @Bean
    public ObjectMapper objectMapper() {
        return JsonMapper.builder()
                .findAndAddModules()
                .build();
    }

    @Bean(name = "kepwareHttpClient", destroyMethod = "close")
    public CloseableHttpClient kepwareHttpClient()
            throws NoSuchAlgorithmException,
                   KeyStoreException,
                   KeyManagementException {

        SSLContext sslContext = SSLContextBuilder.create()
                .loadTrustMaterial(
                        null,
                        TrustAllStrategy.INSTANCE
                )
                .build();

        TlsSocketStrategy tlsSocketStrategy =
                ClientTlsStrategyBuilder.create()
                        .setSslContext(sslContext)
                        .setHostVerificationPolicy(
                                HostnameVerificationPolicy.CLIENT
                        )
                        .setHostnameVerifier(
                                NoopHostnameVerifier.INSTANCE
                        )
                        .buildClassic();

        ConnectionConfig connectionConfig =
                ConnectionConfig.custom()
                        .setConnectTimeout(
                                Timeout.ofSeconds(10)
                        )
                        .setSocketTimeout(
                                Timeout.ofSeconds(30)
                        )
                        .build();

        RequestConfig requestConfig =
                RequestConfig.custom()
                        .setConnectionRequestTimeout(
                                Timeout.ofSeconds(10)
                        )
                        .setResponseTimeout(
                                Timeout.ofSeconds(30)
                        )
                        .setExpectContinueEnabled(false)
                        .build();

        PoolingHttpClientConnectionManager connectionManager =
                PoolingHttpClientConnectionManagerBuilder.create()
                        .setTlsSocketStrategy(tlsSocketStrategy)
                        .setDefaultConnectionConfig(connectionConfig)
                        .setMaxConnTotal(20)
                        .setMaxConnPerRoute(10)
                        .build();

        return HttpClients.custom()
                .setConnectionManager(connectionManager)
                .setDefaultRequestConfig(requestConfig)
                .evictExpiredConnections()
                .build();
    }

    @Bean("kepwareRestClient")
    public RestClient kepwareRestClient(
            RestClient.Builder builder,
            @Qualifier("kepwareHttpClient")
            CloseableHttpClient kepwareHttpClient,
            @Value("${kepware.base-url}")
            String baseUrl,
            @Value("${kepware.username}")
            String username,
            @Value("${kepware.password}")
            String password) {

        HttpComponentsClientHttpRequestFactory requestFactory =
                new HttpComponentsClientHttpRequestFactory(
                        kepwareHttpClient
                );

        requestFactory.setConnectionRequestTimeout(
                Duration.ofSeconds(10)
        );

        return builder
                .baseUrl(baseUrl)
                .requestFactory(requestFactory)
                .defaultHeaders(headers ->
                        headers.setBasicAuth(
                                username,
                                password
                        )
                )
                .build();
    }
}