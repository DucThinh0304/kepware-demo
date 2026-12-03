package com.fpt.kepware.controller;

import com.fpt.kepware.dto.ChannelCreationResponse;
import com.fpt.kepware.dto.CreateChannelRequest;
import com.fpt.kepware.service.ChannelService;

import jakarta.validation.Valid;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/channels")
public class ChannelController {

    private final ChannelService channelService;

    public ChannelController(ChannelService channelService) {
        this.channelService = channelService;
    }

    @GetMapping
    public Object getChannels() {
        return channelService.getChannels();
    }

    @GetMapping("/{name}")
    public Object getChannel(@PathVariable String name) {
        return channelService.getChannel(name);
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public ChannelCreationResponse createChannel(@Valid @RequestBody CreateChannelRequest request) {
        return channelService.createChannel(request);
    }

    @PutMapping("/{name}")
    public Object updateChannel(@PathVariable String name, @Valid @RequestBody CreateChannelRequest request) {
        return channelService.updateChannel(name, request);
    }

    @DeleteMapping("/{name}")
    public ResponseEntity<Void> deleteChannel(@PathVariable String name) {
        channelService.deleteChannel(name);
        return ResponseEntity.noContent().build();
    }
}
