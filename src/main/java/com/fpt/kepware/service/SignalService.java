package com.fpt.kepware.service;

import static com.fpt.kepware.service.KepwareClient.DESCRIPTION;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fpt.kepware.config.CacheConfig;
import com.fpt.kepware.dto.GroupSignalRequest;
import com.fpt.kepware.dto.SignalRequest;

import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.cache.annotation.Caching;
import org.springframework.stereotype.Service;

/** Signal groups in our API = tag groups in Kepware; signals = tags. */
@Service
public class SignalService {

    private static final String GROUP = "/project/channels/{channel}/devices/{device}/tag_groups/{group}";
    private static final String TAG = GROUP + "/tags/{tag}";

    private final KepwareClient kepware;

    public SignalService(KepwareClient kepware) {
        this.kepware = kepware;
    }

    // ---- signal groups (Kepware tag groups) ----

    @Cacheable(cacheNames = CacheConfig.TAG_GROUPS, key = "'list:' + #channelName + ':' + #assetName")
    public Object getGroups(String channelName, String assetName) {
        return kepware.list(GROUP, channelName, assetName);
    }

    @Cacheable(cacheNames = CacheConfig.TAG_GROUPS, key = "#channelName + ':' + #assetName + ':' + #groupName")
    public Object getGroup(String channelName, String assetName, String groupName) {
        return kepware.get(GROUP, channelName, assetName, groupName);
    }

    @CacheEvict(cacheNames = CacheConfig.TAG_GROUPS, allEntries = true)
    public Object createGroup(GroupSignalRequest request) {
        return kepware.create(GROUP, toBody(request), request.channelName(), request.assetName());
    }

    @Caching(evict = {
            @CacheEvict(cacheNames = CacheConfig.TAG_GROUPS, allEntries = true),
            @CacheEvict(cacheNames = CacheConfig.SIGNALS, allEntries = true)
    })
    public Object updateGroup(String currentGroupName, GroupSignalRequest request) {
        return kepware.update(GROUP, toBody(request),
                request.channelName(), request.assetName(), currentGroupName);
    }

    @Caching(evict = {
            @CacheEvict(cacheNames = CacheConfig.TAG_GROUPS, allEntries = true),
            @CacheEvict(cacheNames = CacheConfig.SIGNALS, allEntries = true)
    })
    public void deleteGroup(String channelName, String assetName, String groupName) {
        kepware.delete(GROUP, channelName, assetName, groupName);
    }

    // ---- signals (Kepware tags) ----

    @Cacheable(cacheNames = CacheConfig.SIGNALS, key = "'list:' + #channelName + ':' + #assetName + ':' + #groupName")
    public Object getSignals(String channelName, String assetName, String groupName) {
        return kepware.list(TAG, channelName, assetName, groupName);
    }

    @Cacheable(cacheNames = CacheConfig.SIGNALS, key = "#channelName + ':' + #assetName + ':' + #groupName + ':' + #signalName")
    public Object getSignal(String channelName, String assetName, String groupName, String signalName) {
        return kepware.get(TAG, channelName, assetName, groupName, signalName);
    }

    @CacheEvict(cacheNames = CacheConfig.SIGNALS, allEntries = true)
    public Object createSignal(SignalRequest request) {
        return kepware.create(TAG, toBody(request),
                request.channelName(), request.assetName(), request.groupName());
    }

    @CacheEvict(cacheNames = CacheConfig.SIGNALS, allEntries = true)
    public Object updateSignal(String currentSignalName, SignalRequest request) {
        return kepware.update(TAG, toBody(request),
                request.channelName(), request.assetName(), request.groupName(), currentSignalName);
    }

    @CacheEvict(cacheNames = CacheConfig.SIGNALS, allEntries = true)
    public void deleteSignal(String channelName, String assetName, String groupName, String signalName) {
        kepware.delete(TAG, channelName, assetName, groupName, signalName);
    }

    private ObjectNode toBody(GroupSignalRequest request) {
        ObjectNode body = kepware.newBody(request.groupName());
        if (request.description() != null) {
            body.put(DESCRIPTION, request.description());
        }
        return body;
    }

    private ObjectNode toBody(SignalRequest request) {
        ObjectNode body = kepware.newBody(request.signalName())
                .put("servermain.TAG_ADDRESS", request.address());
        // optional fields: leave out so Kepware keeps its defaults
        if (request.description() != null) body.put(DESCRIPTION, request.description());
        if (request.dataType() != null) body.put("servermain.TAG_DATA_TYPE", request.dataType());
        if (request.readWriteAccess() != null) body.put("servermain.TAG_READ_WRITE_ACCESS", request.readWriteAccess());
        if (request.scanRateMilliseconds() != null) body.put("servermain.TAG_SCAN_RATE_MILLISECONDS", request.scanRateMilliseconds());
        return body;
    }
}
