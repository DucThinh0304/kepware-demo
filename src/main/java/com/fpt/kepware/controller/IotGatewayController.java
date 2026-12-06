package com.fpt.kepware.controller;

import com.fpt.kepware.dto.GatewayProvisionRequest;
import com.fpt.kepware.dto.GatewayProvisionResult;
import com.fpt.kepware.dto.IotItemRequest;
import com.fpt.kepware.dto.MqttClientRequest;
import com.fpt.kepware.dto.RestServerRequest;
import com.fpt.kepware.service.GatewayProvisioningService;
import com.fpt.kepware.service.IotGatewayService;

import jakarta.validation.Valid;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/iot-gateway")
public class IotGatewayController {

    private final IotGatewayService iotGateway;
    private final GatewayProvisioningService provisioning;

    public IotGatewayController(IotGatewayService iotGateway, GatewayProvisioningService provisioning) {
        this.iotGateway = iotGateway;
        this.provisioning = provisioning;
    }

    /** One call: MQTT client agent + IoT items for the chosen devices (all their tags) and single tags. */
    @PostMapping("/provision")
    public GatewayProvisionResult provision(@Valid @RequestBody GatewayProvisionRequest request,
                                            @RequestParam(defaultValue = "false") boolean dryRun) {
        return provisioning.provision(request, dryRun);
    }

    // ---- MQTT clients ----

    @GetMapping("/mqtt-clients")
    public Object getMqttClients() {
        return iotGateway.getMqttClients();
    }

    @GetMapping("/mqtt-clients/{name}")
    public Object getMqttClient(@PathVariable String name) {
        return iotGateway.getMqttClient(name);
    }

    @PostMapping("/mqtt-clients")
    @ResponseStatus(HttpStatus.CREATED)
    public Object createMqttClient(@Valid @RequestBody MqttClientRequest request) {
        return iotGateway.createMqttClient(request);
    }

    @PutMapping("/mqtt-clients/{name}")
    public Object updateMqttClient(@PathVariable String name, @Valid @RequestBody MqttClientRequest request) {
        return iotGateway.updateMqttClient(name, request);
    }

    @DeleteMapping("/mqtt-clients/{name}")
    public ResponseEntity<Void> deleteMqttClient(@PathVariable String name) {
        iotGateway.deleteMqttClient(name);
        return ResponseEntity.noContent().build();
    }

    // ---- REST servers ----

    @GetMapping("/rest-servers")
    public Object getRestServers() {
        return iotGateway.getRestServers();
    }

    @GetMapping("/rest-servers/{name}")
    public Object getRestServer(@PathVariable String name) {
        return iotGateway.getRestServer(name);
    }

    @PostMapping("/rest-servers")
    @ResponseStatus(HttpStatus.CREATED)
    public Object createRestServer(@Valid @RequestBody RestServerRequest request) {
        return iotGateway.createRestServer(request);
    }

    @PutMapping("/rest-servers/{name}")
    public Object updateRestServer(@PathVariable String name, @Valid @RequestBody RestServerRequest request) {
        return iotGateway.updateRestServer(name, request);
    }

    @DeleteMapping("/rest-servers/{name}")
    public ResponseEntity<Void> deleteRestServer(@PathVariable String name) {
        iotGateway.deleteRestServer(name);
        return ResponseEntity.noContent().build();
    }

    // ---- IoT items, under either agent kind: /mqtt-clients/{agent}/iot-items or /rest-servers/{agent}/iot-items ----

    @GetMapping("/{agentKind}/{agentName}/iot-items")
    public Object getIotItems(@PathVariable String agentKind, @PathVariable String agentName) {
        return iotGateway.getIotItems(kepwareCollection(agentKind), agentName);
    }

    @GetMapping("/{agentKind}/{agentName}/iot-items/{itemName}")
    public Object getIotItem(@PathVariable String agentKind, @PathVariable String agentName,
                             @PathVariable String itemName) {
        return iotGateway.getIotItem(kepwareCollection(agentKind), agentName, itemName);
    }

    @PostMapping("/{agentKind}/{agentName}/iot-items")
    @ResponseStatus(HttpStatus.CREATED)
    public Object createIotItem(@PathVariable String agentKind, @PathVariable String agentName,
                                @Valid @RequestBody IotItemRequest request) {
        return iotGateway.createIotItem(kepwareCollection(agentKind), agentName, request);
    }

    @PutMapping("/{agentKind}/{agentName}/iot-items/{itemName}")
    public Object updateIotItem(@PathVariable String agentKind, @PathVariable String agentName,
                                @PathVariable String itemName, @Valid @RequestBody IotItemRequest request) {
        return iotGateway.updateIotItem(kepwareCollection(agentKind), agentName, itemName, request);
    }

    @DeleteMapping("/{agentKind}/{agentName}/iot-items/{itemName}")
    public ResponseEntity<Void> deleteIotItem(@PathVariable String agentKind, @PathVariable String agentName,
                                              @PathVariable String itemName) {
        iotGateway.deleteIotItem(kepwareCollection(agentKind), agentName, itemName);
        return ResponseEntity.noContent().build();
    }

    private static String kepwareCollection(String agentKind) {
        return switch (agentKind) {
            case "mqtt-clients" -> "mqtt_clients";
            case "rest-servers" -> "rest_servers";
            default -> throw new IllegalArgumentException("Agent kind must be mqtt-clients or rest-servers");
        };
    }
}
