package com.fpt.kepware.config;

import java.time.Duration;
import java.util.List;

import com.github.benmanes.caffeine.cache.Caffeine;

import org.springframework.cache.CacheManager;
import org.springframework.cache.annotation.EnableCaching;
import org.springframework.cache.caffeine.CaffeineCacheManager;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Local Caffeine metadata caching for Kepware Configuration API reads.
 * Live telemetry (MQTT -> InfluxDB 3) and live OPC-UA tag reads/writes/status are NEVER cached here.
 */
@Configuration
@EnableCaching
public class CacheConfig {

    public static final String CHANNELS = "channels";
    public static final String DEVICES = "devices";
    public static final String TAG_GROUPS = "tagGroups";
    public static final String SIGNALS = "signals";
    public static final String IOT_AGENTS = "iotAgents";
    public static final String IOT_ITEMS = "iotItems";
    public static final String ALERT_RULES = "alertRules";

    public static final List<String> ALL_CACHES = List.of(
            CHANNELS, DEVICES, TAG_GROUPS, SIGNALS, IOT_AGENTS, IOT_ITEMS, ALERT_RULES);

    @Bean
    public CacheManager cacheManager(CacheProperties props) {
        CaffeineCacheManager manager = new CaffeineCacheManager();
        manager.setCacheNames(ALL_CACHES);
        manager.setAllowNullValues(false);
        manager.setCaffeine(Caffeine.newBuilder()
                .expireAfterWrite(Duration.ofSeconds(props.ttlSeconds()))
                .maximumSize(props.maxSize())
                .recordStats());
        return manager;
    }
}
