package com.fpt.kepware.controller;

import java.util.LinkedHashMap;
import java.util.Map;

import com.fpt.kepware.config.CacheConfig;
import com.fpt.kepware.config.CacheProperties;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.stats.CacheStats;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cache.CacheManager;
import org.springframework.cache.caffeine.CaffeineCache;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Operational endpoints to inspect Caffeine cache hit/miss stats and flush metadata caches on demand. */
@RestController
@RequestMapping("/api/cache")
public class CacheController {

    private static final Logger log = LoggerFactory.getLogger(CacheController.class);

    private final CacheManager cacheManager;
    private final CacheProperties cacheProperties;

    public CacheController(CacheManager cacheManager, CacheProperties cacheProperties) {
        this.cacheManager = cacheManager;
        this.cacheProperties = cacheProperties;
    }

    @GetMapping("/stats")
    public Map<String, Object> getStats() {
        Map<String, Object> caches = new LinkedHashMap<>();
        for (String name : CacheConfig.ALL_CACHES) {
            org.springframework.cache.Cache springCache = cacheManager.getCache(name);
            if (springCache instanceof CaffeineCache caffeineCache) {
                Cache<Object, Object> nativeCache = caffeineCache.getNativeCache();
                CacheStats stats = nativeCache.stats();
                Map<String, Object> entry = new LinkedHashMap<>();
                entry.put("estimatedSize", nativeCache.estimatedSize());
                entry.put("hitCount", stats.hitCount());
                entry.put("missCount", stats.missCount());
                entry.put("hitRate", stats.hitRate());
                entry.put("evictionCount", stats.evictionCount());
                caches.put(name, entry);
            }
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("ttlSeconds", cacheProperties.ttlSeconds());
        result.put("maxSize", cacheProperties.maxSize());
        result.put("caches", caches);
        return result;
    }

    @DeleteMapping
    public ResponseEntity<Map<String, Object>> evictAll() {
        int cleared = 0;
        for (String name : CacheConfig.ALL_CACHES) {
            org.springframework.cache.Cache cache = cacheManager.getCache(name);
            if (cache != null) {
                cache.clear();
                cleared++;
            }
        }
        log.atInfo()
                .addKeyValue("event", "cache_evict_all")
                .addKeyValue("clearedCaches", cleared)
                .log("Cleared all metadata caches");
        return ResponseEntity.ok(Map.of("message", "All metadata caches cleared", "clearedCaches", cleared));
    }

    @DeleteMapping("/{cacheName}")
    public ResponseEntity<Map<String, Object>> evictOne(@PathVariable String cacheName) {
        org.springframework.cache.Cache cache = cacheManager.getCache(cacheName);
        if (cache == null) {
            throw new IllegalArgumentException("Unknown cache name: " + cacheName + ". Valid names: " + CacheConfig.ALL_CACHES);
        }
        cache.clear();
        log.atInfo()
                .addKeyValue("event", "cache_evict")
                .addKeyValue("cacheName", cacheName)
                .log("Cleared metadata cache");
        return ResponseEntity.ok(Map.of("message", "Cache cleared", "cacheName", cacheName));
    }
}
