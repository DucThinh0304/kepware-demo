package com.fpt.kepware.service;

import static com.fpt.kepware.service.KepwareClient.DESCRIPTION;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fpt.kepware.config.CacheConfig;
import com.fpt.kepware.dto.ChannelCreationResponse;
import com.fpt.kepware.dto.CreateChannelRequest;

import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.cache.annotation.Caching;
import org.springframework.stereotype.Service;

/** Kepware channels. */
@Service
public class ChannelService {

    private static final String CHANNEL = "/project/channels/{channel}";
    private static final String DRIVER = "servermain.MULTIPLE_TYPES_DEVICE_DRIVER";

    private final KepwareClient kepware;

    public ChannelService(KepwareClient kepware) {
        this.kepware = kepware;
    }

    @Cacheable(cacheNames = CacheConfig.CHANNELS, key = "'all'")
    public Object getChannels() {
        return kepware.list(CHANNEL);
    }

    @Cacheable(cacheNames = CacheConfig.CHANNELS, key = "#name")
    public Object getChannel(String name) {
        return kepware.get(CHANNEL, name);
    }

    @CacheEvict(cacheNames = CacheConfig.CHANNELS, allEntries = true)
    public ChannelCreationResponse createChannel(CreateChannelRequest request) {
        ObjectNode body = kepware.newBody(request.name())
                .put(DESCRIPTION, request.description())
                .put(DRIVER, request.driver());
        return new ChannelCreationResponse(
                "Channel created successfully", request.name(), kepware.create(CHANNEL, body));
    }

    @Caching(evict = {
            @CacheEvict(cacheNames = CacheConfig.CHANNELS, allEntries = true),
            @CacheEvict(cacheNames = CacheConfig.DEVICES, allEntries = true),
            @CacheEvict(cacheNames = CacheConfig.TAG_GROUPS, allEntries = true),
            @CacheEvict(cacheNames = CacheConfig.SIGNALS, allEntries = true)
    })
    public Object updateChannel(String currentName, CreateChannelRequest request) {
        ObjectNode body = kepware.newBody(request.name()).put(DRIVER, request.driver());
        if (request.description() != null) {
            body.put(DESCRIPTION, request.description());
        }
        return kepware.update(CHANNEL, body, currentName);
    }

    @Caching(evict = {
            @CacheEvict(cacheNames = CacheConfig.CHANNELS, allEntries = true),
            @CacheEvict(cacheNames = CacheConfig.DEVICES, allEntries = true),
            @CacheEvict(cacheNames = CacheConfig.TAG_GROUPS, allEntries = true),
            @CacheEvict(cacheNames = CacheConfig.SIGNALS, allEntries = true)
    })
    public void deleteChannel(String name) {
        kepware.delete(CHANNEL, name);
    }
}
