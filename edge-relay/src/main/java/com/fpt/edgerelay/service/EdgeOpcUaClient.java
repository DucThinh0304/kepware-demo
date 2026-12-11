package com.fpt.edgerelay.service;

import static org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.Unsigned.uint;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import com.fpt.edgerelay.config.EdgeRelayProperties;
import com.fpt.edgerelay.dto.TagValueReading;

import jakarta.annotation.PreDestroy;

import org.eclipse.milo.opcua.sdk.client.OpcUaClient;
import org.eclipse.milo.opcua.sdk.client.identity.AnonymousProvider;
import org.eclipse.milo.opcua.sdk.client.identity.IdentityProvider;
import org.eclipse.milo.opcua.sdk.client.identity.UsernameProvider;
import org.eclipse.milo.opcua.stack.core.UaException;
import org.eclipse.milo.opcua.stack.core.security.SecurityPolicy;
import org.eclipse.milo.opcua.stack.core.types.builtin.DataValue;
import org.eclipse.milo.opcua.stack.core.types.builtin.DateTime;
import org.eclipse.milo.opcua.stack.core.types.builtin.LocalizedText;
import org.eclipse.milo.opcua.stack.core.types.builtin.NodeId;
import org.eclipse.milo.opcua.stack.core.types.builtin.StatusCode;
import org.eclipse.milo.opcua.stack.core.types.builtin.Variant;
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.UByte;
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.UInteger;
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.ULong;
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.UShort;
import org.eclipse.milo.opcua.stack.core.types.enumerated.TimestampsToReturn;
import org.eclipse.milo.opcua.stack.core.types.structured.EndpointDescription;
import org.eclipse.milo.opcua.stack.core.util.EndpointUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/** Self-contained Eclipse Milo OPC-UA client for polling Kepware Server tags. */
@Service
public class EdgeOpcUaClient {

    private static final Logger log = LoggerFactory.getLogger(EdgeOpcUaClient.class);

    private final EdgeRelayProperties props;
    private volatile OpcUaClient client;
    private volatile boolean connected;

    public EdgeOpcUaClient(EdgeRelayProperties props) {
        this.props = props;
    }

    public List<TagValueReading> readTags(List<String> tagPaths) {
        if (!props.opcuaEnabled()) {
            throw new IllegalStateException("OPC-UA client is disabled (edge-relay.opcua-enabled=false)");
        }
        if (tagPaths == null || tagPaths.isEmpty()) {
            return List.of();
        }
        List<NodeId> nodeIds = tagPaths.stream()
                .map(path -> new NodeId(props.opcuaNamespaceIndex(), path))
                .toList();
        try {
            OpcUaClient active = ensureConnected();
            List<DataValue> values = active.readValues(0.0, TimestampsToReturn.Both, nodeIds);
            List<TagValueReading> readings = new ArrayList<>(tagPaths.size());
            Instant fallback = Instant.now();
            for (int i = 0; i < tagPaths.size(); i++) {
                String tagName = lastSegment(tagPaths.get(i));
                DataValue dv = values.get(i);
                StatusCode sc = dv.getStatusCode();
                boolean good = sc != null && sc.isGood();
                Variant variant = dv.getValue();
                Object rawValue = (variant == null || variant.isNull()) ? null : unwrapValue(variant.getValue());
                Instant ts = toInstant(dv.getSourceTime());
                if (ts == null) {
                    ts = toInstant(dv.getServerTime());
                }
                if (ts == null) {
                    ts = fallback;
                }
                readings.add(new TagValueReading(tagName, rawValue, good, ts));
            }
            return readings;
        } catch (UaException e) {
            connected = false;
            throw new IllegalStateException("OPC-UA read failed: " + e.getMessage(), e);
        }
    }

    public boolean isConnected() {
        return connected;
    }

    private synchronized OpcUaClient ensureConnected() throws UaException {
        if (client != null && connected) {
            return client;
        }
        if (client != null) {
            try {
                client.disconnect();
            } catch (Exception ignored) {
                // ignore cleanup error
            }
            client = null;
            connected = false;
        }

        SecurityPolicy policy = resolveSecurityPolicy(props.opcuaSecurityPolicy());
        boolean hasAuth = props.opcuaUsername() != null && !props.opcuaUsername().isBlank();
        IdentityProvider identity = hasAuth
                ? new UsernameProvider(props.opcuaUsername(), props.opcuaPassword())
                : AnonymousProvider.INSTANCE;

        String host = EndpointUtil.getHost(props.opcuaEndpointUrl());
        int port = EndpointUtil.getPort(props.opcuaEndpointUrl());

        OpcUaClient created = OpcUaClient.create(
                props.opcuaEndpointUrl(),
                endpoints -> selectEndpoint(endpoints, policy, host, port),
                transportConfig -> {},
                configBuilder -> configBuilder
                        .setApplicationName(LocalizedText.english("Edge Relay OPC-UA Client"))
                        .setApplicationUri("urn:fpt:edgerelay:opcua:client")
                        .setIdentityProvider(identity)
                        .setRequestTimeout(uint(props.opcuaRequestTimeoutMs())));

        created.connect();
        this.client = created;
        this.connected = true;
        log.info("Edge Relay connected to OPC-UA endpoint {}", props.opcuaEndpointUrl());
        return created;
    }

    private static Optional<EndpointDescription> selectEndpoint(
            List<EndpointDescription> endpoints, SecurityPolicy desiredPolicy, String host, int port) {
        return endpoints.stream()
                .filter(e -> desiredPolicy.getUri().equals(e.getSecurityPolicyUri()))
                .findFirst()
                .map(e -> host != null && port > 0 ? EndpointUtil.updateUrl(e, host, port) : e);
    }

    private static SecurityPolicy resolveSecurityPolicy(String name) {
        for (SecurityPolicy policy : SecurityPolicy.values()) {
            if (policy.name().equalsIgnoreCase(name.trim())) {
                return policy;
            }
        }
        return SecurityPolicy.None;
    }

    private static Object unwrapValue(Object value) {
        if (value instanceof UByte ub) return ub.intValue();
        if (value instanceof UShort us) return us.intValue();
        if (value instanceof UInteger ui) return ui.longValue();
        if (value instanceof ULong ul) return ul.toBigInteger();
        if (value instanceof DateTime dt) return dt.getJavaInstant();
        return value;
    }

    private static Instant toInstant(DateTime dt) {
        return (dt == null || dt.isNull()) ? null : dt.getJavaInstant();
    }

    private static String lastSegment(String path) {
        int idx = path.lastIndexOf('.');
        return idx >= 0 && idx < path.length() - 1 ? path.substring(idx + 1) : path;
    }

    @PreDestroy
    public synchronized void disconnect() {
        if (client != null) {
            try {
                client.disconnect();
            } catch (Exception ignored) {
                // ignore
            } finally {
                client = null;
                connected = false;
            }
        }
    }
}
