package com.fpt.kepware.controller;

import com.fpt.kepware.dto.AssetDeviceRequest;
import com.fpt.kepware.dto.AssetStatusResponse;
import com.fpt.kepware.service.DeviceService;
import com.fpt.kepware.service.OpcUaClientService;

import jakarta.validation.Valid;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

/** Assets = Kepware devices (CRUD via Config API, runtime enable/disable via OPC-UA). */
@RestController
@RequestMapping("/api/assets")
public class AssetController {

    private final DeviceService deviceService;
    private final OpcUaClientService opcUaClientService;

    public AssetController(DeviceService deviceService, OpcUaClientService opcUaClientService) {
        this.deviceService = deviceService;
        this.opcUaClientService = opcUaClientService;
    }

    @GetMapping
    public Object getAssets(@RequestParam String channelName) {
        return deviceService.getDevices(channelName);
    }

    @GetMapping("/{assetName}")
    public Object getAsset(@PathVariable String assetName, @RequestParam String channelName) {
        return deviceService.getDevice(channelName, assetName);
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public Object registerAsset(@Valid @RequestBody AssetDeviceRequest request) {
        return deviceService.createDevice(request);
    }

    /** The body may carry a new assetName to rename the device. */
    @PutMapping("/{currentAssetName}")
    public Object updateAsset(@PathVariable String currentAssetName, @Valid @RequestBody AssetDeviceRequest request) {
        return deviceService.updateDevice(currentAssetName, request);
    }

    @DeleteMapping("/{assetName}")
    public ResponseEntity<Void> deleteAsset(@PathVariable String assetName, @RequestParam String channelName) {
        deviceService.deleteDevice(channelName, assetName);
        return ResponseEntity.noContent().build();
    }

    /** Reads the asset's runtime enabled state from Kepware via OPC-UA (_System._Enabled). */
    @GetMapping("/{assetName}/status")
    public AssetStatusResponse getAssetStatus(@PathVariable String assetName, @RequestParam String channelName) {
        return opcUaClientService.getAssetStatus(channelName, assetName);
    }

    /** Enables the asset at runtime via OPC-UA write to _System._Enabled = true. */
    @PutMapping("/{assetName}/enable")
    public AssetStatusResponse enableAsset(@PathVariable String assetName, @RequestParam String channelName) {
        return opcUaClientService.setAssetEnabled(channelName, assetName, true);
    }

    /** Disables the asset at runtime via OPC-UA write to _System._Enabled = false. */
    @PutMapping("/{assetName}/disable")
    public AssetStatusResponse disableAsset(@PathVariable String assetName, @RequestParam String channelName) {
        return opcUaClientService.setAssetEnabled(channelName, assetName, false);
    }
}
