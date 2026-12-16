package com.fpt.kepware.service;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fpt.kepware.config.CacheConfig;
import com.fpt.kepware.dto.AssetDeviceRequest;

import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.cache.annotation.Caching;
import org.springframework.stereotype.Service;

/** Assets in our API = devices in Kepware. */
@Service
public class DeviceService {

    private static final String DEVICE = "/project/channels/{channel}/devices/{device}";

    private final KepwareClient kepware;

    public DeviceService(KepwareClient kepware) {
        this.kepware = kepware;
    }

    @Cacheable(cacheNames = CacheConfig.DEVICES, key = "'list:' + #channelName")
    public Object getDevices(String channelName) {
        return kepware.list(DEVICE, channelName);
    }

    @Cacheable(cacheNames = CacheConfig.DEVICES, key = "#channelName + ':' + #assetName")
    public Object getDevice(String channelName, String assetName) {
        return kepware.get(DEVICE, channelName, assetName);
    }

    @CacheEvict(cacheNames = CacheConfig.DEVICES, allEntries = true)
    public Object createDevice(AssetDeviceRequest request) {
        return kepware.create(DEVICE, toBody(request), request.channelName());
    }

    @Caching(evict = {
            @CacheEvict(cacheNames = CacheConfig.DEVICES, allEntries = true),
            @CacheEvict(cacheNames = CacheConfig.TAG_GROUPS, allEntries = true),
            @CacheEvict(cacheNames = CacheConfig.SIGNALS, allEntries = true)
    })
    public Object updateDevice(String currentAssetName, AssetDeviceRequest request) {
        return kepware.update(DEVICE, toBody(request), request.channelName(), currentAssetName);
    }

    @Caching(evict = {
            @CacheEvict(cacheNames = CacheConfig.DEVICES, allEntries = true),
            @CacheEvict(cacheNames = CacheConfig.TAG_GROUPS, allEntries = true),
            @CacheEvict(cacheNames = CacheConfig.SIGNALS, allEntries = true)
    })
    public void deleteDevice(String channelName, String assetName) {
        kepware.delete(DEVICE, channelName, assetName);
    }

    private ObjectNode toBody(AssetDeviceRequest request) {
        ObjectNode body = kepware.newBody(request.assetName())
                .put("servermain.MULTIPLE_TYPES_DEVICE_DRIVER", request.driver())
                .put("servermain.DEVICE_MODEL", request.deviceModel() == null ? 0 : request.deviceModel())
                .put("servermain.DEVICE_ID_STRING", request.deviceId());
        if (request.scanMode() != null) {
            body.put("servermain.DEVICE_SCAN_MODE", request.scanMode());
        }
        if (request.scanModeRateMs() != null) {
            body.put("servermain.DEVICE_SCAN_MODE_RATE_MS", request.scanModeRateMs());
        }
        return body;
    }
}
