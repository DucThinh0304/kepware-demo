package com.fpt.kepware.controller;

import com.fpt.kepware.dto.GroupSignalRequest;
import com.fpt.kepware.dto.SignalRequest;
import com.fpt.kepware.service.SignalService;

import jakarta.validation.Valid;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

/** Signal groups = Kepware tag groups; signals = Kepware tags. */
@RestController
@RequestMapping("/api/assets/{assetName}/signal-groups")
public class SignalController {

    private final SignalService signalService;

    public SignalController(SignalService signalService) {
        this.signalService = signalService;
    }

    // ---- signal groups ----

    @GetMapping
    public Object getGroups(@PathVariable String assetName, @RequestParam String channelName) {
        return signalService.getGroups(channelName, assetName);
    }

    @GetMapping("/{groupName}")
    public Object getGroup(@PathVariable String assetName, @PathVariable String groupName,
                           @RequestParam String channelName) {
        return signalService.getGroup(channelName, assetName, groupName);
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public Object createGroup(@PathVariable String assetName, @Valid @RequestBody GroupSignalRequest request) {
        requireSame("Asset", assetName, request.assetName());
        return signalService.createGroup(request);
    }

    @PutMapping("/{currentGroupName}")
    public Object updateGroup(@PathVariable String assetName, @PathVariable String currentGroupName,
                              @Valid @RequestBody GroupSignalRequest request) {
        requireSame("Asset", assetName, request.assetName());
        return signalService.updateGroup(currentGroupName, request);
    }

    @DeleteMapping("/{groupName}")
    public ResponseEntity<Void> deleteGroup(@PathVariable String assetName, @PathVariable String groupName,
                                            @RequestParam String channelName) {
        signalService.deleteGroup(channelName, assetName, groupName);
        return ResponseEntity.noContent().build();
    }

    // ---- signals ----

    @GetMapping("/{groupName}/signals")
    public Object getSignals(@PathVariable String assetName, @PathVariable String groupName,
                             @RequestParam String channelName) {
        return signalService.getSignals(channelName, assetName, groupName);
    }

    @GetMapping("/{groupName}/signals/{signalName}")
    public Object getSignal(@PathVariable String assetName, @PathVariable String groupName,
                            @PathVariable String signalName, @RequestParam String channelName) {
        return signalService.getSignal(channelName, assetName, groupName, signalName);
    }

    @PostMapping("/{groupName}/signals")
    @ResponseStatus(HttpStatus.CREATED)
    public Object createSignal(@PathVariable String assetName, @PathVariable String groupName,
                               @Valid @RequestBody SignalRequest request) {
        requireSame("Asset", assetName, request.assetName());
        requireSame("Group", groupName, request.groupName());
        return signalService.createSignal(request);
    }

    @PutMapping("/{groupName}/signals/{currentSignalName}")
    public Object updateSignal(@PathVariable String assetName, @PathVariable String groupName,
                               @PathVariable String currentSignalName, @Valid @RequestBody SignalRequest request) {
        requireSame("Asset", assetName, request.assetName());
        requireSame("Group", groupName, request.groupName());
        return signalService.updateSignal(currentSignalName, request);
    }

    @DeleteMapping("/{groupName}/signals/{signalName}")
    public ResponseEntity<Void> deleteSignal(@PathVariable String assetName, @PathVariable String groupName,
                                             @PathVariable String signalName, @RequestParam String channelName) {
        signalService.deleteSignal(channelName, assetName, groupName, signalName);
        return ResponseEntity.noContent().build();
    }

    private static void requireSame(String what, String inPath, String inBody) {
        if (!inPath.equals(inBody)) {
            throw new IllegalArgumentException(what + " name in URL and request body must match");
        }
    }
}
