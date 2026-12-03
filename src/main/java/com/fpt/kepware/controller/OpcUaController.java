package com.fpt.kepware.controller;

import java.util.List;
import java.util.Map;

import com.fpt.kepware.dto.OpcUaBatchReadRequest;
import com.fpt.kepware.dto.OpcUaTagReadResponse;
import com.fpt.kepware.dto.OpcUaTagWriteRequest;
import com.fpt.kepware.dto.OpcUaTagWriteResponse;
import com.fpt.kepware.service.OpcUaClientService;

import jakarta.validation.Valid;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** Direct OPC-UA tag read/write endpoints backed by Eclipse Milo. */
@RestController
@RequestMapping("/api/opcua")
public class OpcUaController {

    private final OpcUaClientService opcUa;

    public OpcUaController(OpcUaClientService opcUa) {
        this.opcUa = opcUa;
    }

    @GetMapping("/status")
    public Map<String, Object> getStatus() {
        return opcUa.getStatus();
    }

    /**
     * Reads one tag by full OPC-UA nodeId (e.g. ns=2;s=DemoChannel.Device1.Sensors.Tag01_Temperature)
     * OR by channel + device + tag query parameters.
     */
    @GetMapping("/tags")
    public OpcUaTagReadResponse readTag(
            @RequestParam(required = false) String nodeId,
            @RequestParam(required = false) String channel,
            @RequestParam(required = false) String device,
            @RequestParam(required = false) String tag) {
        return opcUa.readTag(nodeId, channel, device, tag);
    }

    /** Reads multiple tags in a single OPC-UA batch round-trip. */
    @PostMapping("/tags/read")
    public List<OpcUaTagReadResponse> readTags(@Valid @RequestBody OpcUaBatchReadRequest request) {
        return opcUa.readTags(request.nodeIds());
    }

    /** Writes a value to an OPC-UA tag (auto-detects OPC-UA DataType if not specified). */
    @PostMapping("/tags/write")
    public OpcUaTagWriteResponse writeTag(@Valid @RequestBody OpcUaTagWriteRequest request) {
        return opcUa.writeTag(
                request.nodeId(),
                request.channel(),
                request.device(),
                request.tag(),
                request.value(),
                request.dataType());
    }
}
