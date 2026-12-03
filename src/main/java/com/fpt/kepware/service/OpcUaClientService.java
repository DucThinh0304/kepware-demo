package com.fpt.kepware.service;

import static org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.Unsigned.ubyte;
import static org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.Unsigned.uint;
import static org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.Unsigned.ulong;
import static org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.Unsigned.ushort;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

import com.fpt.kepware.config.OpcUaProperties;
import com.fpt.kepware.dto.AssetStatusResponse;
import com.fpt.kepware.dto.OpcUaTagReadResponse;
import com.fpt.kepware.dto.OpcUaTagWriteResponse;
import com.fpt.kepware.exception.OpcUaException;

import jakarta.annotation.PreDestroy;

import org.eclipse.milo.opcua.sdk.client.OpcUaClient;
import org.eclipse.milo.opcua.sdk.client.identity.AnonymousProvider;
import org.eclipse.milo.opcua.sdk.client.identity.IdentityProvider;
import org.eclipse.milo.opcua.sdk.client.identity.UsernameProvider;
import org.eclipse.milo.opcua.stack.core.AttributeId;
import org.eclipse.milo.opcua.stack.core.OpcUaDataType;
import org.eclipse.milo.opcua.stack.core.StatusCodes;
import org.eclipse.milo.opcua.stack.core.UaException;
import org.eclipse.milo.opcua.stack.core.security.SecurityPolicy;
import org.eclipse.milo.opcua.stack.core.types.builtin.DataValue;
import org.eclipse.milo.opcua.stack.core.types.builtin.DateTime;
import org.eclipse.milo.opcua.stack.core.types.builtin.LocalizedText;
import org.eclipse.milo.opcua.stack.core.types.builtin.NodeId;
import org.eclipse.milo.opcua.stack.core.types.builtin.QualifiedName;
import org.eclipse.milo.opcua.stack.core.types.builtin.StatusCode;
import org.eclipse.milo.opcua.stack.core.types.builtin.Variant;
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.UByte;
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.UInteger;
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.ULong;
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.UShort;
import org.eclipse.milo.opcua.stack.core.types.enumerated.TimestampsToReturn;
import org.eclipse.milo.opcua.stack.core.types.structured.EndpointDescription;
import org.eclipse.milo.opcua.stack.core.types.structured.ReadResponse;
import org.eclipse.milo.opcua.stack.core.types.structured.ReadValueId;
import org.eclipse.milo.opcua.stack.core.util.EndpointUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;

/**
 * Manages an Eclipse Milo OPC-UA client connection to Kepware for direct tag reads/writes
 * and runtime asset enable/disable via {@code _System._Enabled}.
 */
@Service
public class OpcUaClientService {

    private static final Logger log = LoggerFactory.getLogger(OpcUaClientService.class);
    private static final String SYSTEM_ENABLED_SUFFIX = "._System._Enabled";

    private final OpcUaProperties props;
    private final ConcurrentHashMap<String, OpcUaDataType> dataTypeCache = new ConcurrentHashMap<>();
    private volatile OpcUaClient client;
    private volatile boolean connected;

    public OpcUaClientService(OpcUaProperties props) {
        this.props = props;
        if (!props.enabled()) {
            log.info("OPC-UA client is disabled (opcua.enabled=false)");
        }
    }

    public Map<String, Object> getStatus() {
        Map<String, Object> status = new LinkedHashMap<>();
        status.put("enabled", props.enabled());
        status.put("connected", connected);
        status.put("endpointUrl", props.endpointUrl());
        status.put("securityPolicy", props.securityPolicy());
        status.put("namespaceIndex", props.namespaceIndex());
        status.put("authMode", hasCredentials() ? "USERNAME" : "ANONYMOUS");
        return status;
    }

    public OpcUaTagReadResponse readTag(String nodeId, String channel, String device, String tag) {
        NodeId resolved = resolveNodeId(nodeId, channel, device, tag);
        return readTag(resolved);
    }

    public OpcUaTagReadResponse readTag(NodeId nodeId) {
        try {
            OpcUaClient active = ensureConnected();
            DataValue dv = active.readValue(0.0, TimestampsToReturn.Both, nodeId);
            return toReadResponse(nodeId, dv);
        } catch (UaException e) {
            throw new OpcUaException(HttpStatus.SERVICE_UNAVAILABLE, "OPCUA_READ_FAILED",
                    "OPC-UA read failed for " + nodeId.toParseableString() + ": " + e.getMessage(), e);
        }
    }

    public List<OpcUaTagReadResponse> readTags(List<String> rawNodeIds) {
        if (rawNodeIds == null || rawNodeIds.isEmpty()) {
            throw new IllegalArgumentException("At least one nodeId is required");
        }
        List<NodeId> nodeIds = rawNodeIds.stream()
                .map(id -> resolveNodeId(id, null, null, null))
                .toList();
        try {
            OpcUaClient active = ensureConnected();
            List<DataValue> values = active.readValues(0.0, TimestampsToReturn.Both, nodeIds);
            List<OpcUaTagReadResponse> responses = new ArrayList<>(nodeIds.size());
            for (int i = 0; i < nodeIds.size(); i++) {
                responses.add(toReadResponse(nodeIds.get(i), values.get(i)));
            }
            return responses;
        } catch (UaException e) {
            throw new OpcUaException(HttpStatus.SERVICE_UNAVAILABLE, "OPCUA_READ_FAILED",
                    "OPC-UA batch read failed: " + e.getMessage(), e);
        }
    }

    public OpcUaTagWriteResponse writeTag(
            String nodeId, String channel, String device, String tag, Object rawValue, String explicitDataType) {
        NodeId resolved = resolveNodeId(nodeId, channel, device, tag);
        return writeTag(resolved, rawValue, explicitDataType);
    }

    public OpcUaTagWriteResponse writeTag(NodeId nodeId, Object rawValue, String explicitDataType) {
        if (rawValue == null) {
            throw new IllegalArgumentException("Value to write must not be null");
        }
        try {
            OpcUaClient active = ensureConnected();
            OpcUaDataType targetType = (explicitDataType != null && !explicitDataType.isBlank())
                    ? parseDataType(explicitDataType)
                    : resolveNodeDataType(active, nodeId);

            Variant variant = toVariant(rawValue, targetType);
            List<StatusCode> statuses = active.writeValues(
                    List.of(nodeId),
                    List.of(DataValue.valueOnly(variant)));
            StatusCode statusCode = statuses.get(0);

            log.atInfo()
                    .addKeyValue("event", "opcua_write")
                    .addKeyValue("nodeId", nodeId.toParseableString())
                    .addKeyValue("dataType", targetType.name())
                    .addKeyValue("value", rawValue)
                    .addKeyValue("status", formatStatusCode(statusCode))
                    .log("OPC-UA write completed");

            return new OpcUaTagWriteResponse(
                    nodeId.toParseableString(),
                    unwrapValue(variant.getValue()),
                    targetType.name(),
                    formatStatusCode(statusCode),
                    statusCode.isGood());
        } catch (UaException e) {
            throw new OpcUaException(HttpStatus.SERVICE_UNAVAILABLE, "OPCUA_WRITE_FAILED",
                    "OPC-UA write failed for " + nodeId.toParseableString() + ": " + e.getMessage(), e);
        }
    }

    public AssetStatusResponse getAssetStatus(String channelName, String assetName) {
        NodeId nodeId = assetEnabledNodeId(channelName, assetName);
        OpcUaTagReadResponse read = readTag(nodeId);
        Boolean enabled = (read.value() instanceof Boolean b) ? b : null;
        return new AssetStatusResponse(
                channelName, assetName, read.nodeId(), enabled, read.status(), read.good());
    }

    public AssetStatusResponse setAssetEnabled(String channelName, String assetName, boolean enabled) {
        NodeId nodeId = assetEnabledNodeId(channelName, assetName);
        OpcUaTagWriteResponse write = writeTag(nodeId, enabled, OpcUaDataType.Boolean.name());
        return new AssetStatusResponse(
                channelName, assetName, write.nodeId(), enabled, write.status(), write.good());
    }

    public NodeId resolveNodeId(String rawNodeId, String channel, String device, String tag) {
        if (rawNodeId != null && !rawNodeId.isBlank()) {
            String trimmed = rawNodeId.trim();
            if (trimmed.startsWith("ns=") || trimmed.startsWith("i=") || trimmed.startsWith("s=")
                    || trimmed.startsWith("g=") || trimmed.startsWith("b=")) {
                try {
                    return NodeId.parse(trimmed);
                } catch (Exception e) {
                    throw new IllegalArgumentException("Invalid OPC-UA nodeId format: " + trimmed, e);
                }
            }
            return new NodeId(props.namespaceIndex(), trimmed);
        }
        if (isBlank(channel) || isBlank(device) || isBlank(tag)) {
            throw new IllegalArgumentException("Provide either 'nodeId' or all of 'channel', 'device', and 'tag'");
        }
        return new NodeId(props.namespaceIndex(), channel.trim() + "." + device.trim() + "." + tag.trim());
    }

    public NodeId assetEnabledNodeId(String channelName, String assetName) {
        if (isBlank(channelName) || isBlank(assetName)) {
            throw new IllegalArgumentException("Both 'channelName' and 'assetName' are required");
        }
        return new NodeId(props.namespaceIndex(), channelName.trim() + "." + assetName.trim() + SYSTEM_ENABLED_SUFFIX);
    }

    private synchronized OpcUaClient ensureConnected() throws UaException {
        if (!props.enabled()) {
            throw new OpcUaException(HttpStatus.SERVICE_UNAVAILABLE, "OPCUA_DISABLED",
                    "OPC-UA client is disabled (opcua.enabled=false)");
        }
        if (client != null && connected) {
            return client;
        }
        if (client != null) {
            try {
                client.disconnect();
            } catch (Exception ignored) {
                // ignore stale client cleanup errors
            }
            client = null;
            connected = false;
        }

        SecurityPolicy policy = resolveSecurityPolicy(props.securityPolicy());
        IdentityProvider identity = hasCredentials()
                ? new UsernameProvider(props.username(), props.password())
                : AnonymousProvider.INSTANCE;

        String configuredHost = EndpointUtil.getHost(props.endpointUrl());
        int configuredPort = EndpointUtil.getPort(props.endpointUrl());
        long timeoutMs = props.requestTimeoutMs() > 0 ? props.requestTimeoutMs() : 5000L;

        OpcUaClient created = OpcUaClient.create(
                props.endpointUrl(),
                endpoints -> selectEndpoint(endpoints, policy, configuredHost, configuredPort),
                transportConfig -> {},
                configBuilder -> configBuilder
                        .setApplicationName(LocalizedText.english("Kepware Spring Boot OPC-UA Client"))
                        .setApplicationUri("urn:fpt:kepware:opcua:client")
                        .setIdentityProvider(identity)
                        .setRequestTimeout(uint(timeoutMs)));

        created.connect();
        this.client = created;
        this.connected = true;
        log.info("Connected to Kepware OPC-UA server: endpoint={}, policy={}, auth={}",
                props.endpointUrl(), policy.name(), hasCredentials() ? "USERNAME" : "ANONYMOUS");
        return created;
    }

    private static Optional<EndpointDescription> selectEndpoint(
            List<EndpointDescription> endpoints,
            SecurityPolicy desiredPolicy,
            String configuredHost,
            int configuredPort) {
        return endpoints.stream()
                .filter(e -> desiredPolicy.getUri().equals(e.getSecurityPolicyUri()))
                .findFirst()
                .map(e -> configuredHost != null && configuredPort > 0
                        ? EndpointUtil.updateUrl(e, configuredHost, configuredPort)
                        : e);
    }

    private OpcUaDataType resolveNodeDataType(OpcUaClient active, NodeId nodeId) throws UaException {
        String key = nodeId.toParseableString();
        OpcUaDataType cached = dataTypeCache.get(key);
        if (cached != null) {
            return cached;
        }

        ReadValueId readDataTypeAttr = new ReadValueId(
                nodeId, AttributeId.DataType.uid(), null, QualifiedName.NULL_VALUE);
        ReadResponse response = active.read(0.0, TimestampsToReturn.Neither, List.of(readDataTypeAttr));
        DataValue[] results = response.getResults();
        if (results == null || results.length == 0 || results[0].getStatusCode() == null || !results[0].getStatusCode().isGood()) {
            StatusCode sc = (results != null && results.length > 0) ? results[0].getStatusCode() : null;
            String status = formatStatusCode(sc);
            HttpStatus httpStatus = (sc != null && sc.getValue() == StatusCodes.Bad_NodeIdUnknown)
                    ? HttpStatus.NOT_FOUND
                    : HttpStatus.BAD_REQUEST;
            String code = (httpStatus == HttpStatus.NOT_FOUND) ? "OPCUA_NODE_NOT_FOUND" : "OPCUA_DATATYPE_LOOKUP_FAILED";
            throw new OpcUaException(httpStatus, code,
                    "Could not inspect OPC-UA DataType for " + key + " (status=" + status + ")");
        }
        Object rawTypeId = results[0].getValue() == null ? null : results[0].getValue().getValue();
        if (!(rawTypeId instanceof NodeId typeNodeId)) {
            throw new IllegalArgumentException("Unexpected OPC-UA DataType attribute for " + key + ": " + rawTypeId);
        }
        OpcUaDataType resolved = OpcUaDataType.fromNodeId(typeNodeId);
        if (resolved == null) {
            throw new IllegalArgumentException("Unsupported OPC-UA DataType NodeId " + typeNodeId + " for " + key);
        }
        dataTypeCache.put(key, resolved);
        return resolved;
    }

    static Variant toVariant(Object rawValue, OpcUaDataType targetType) {
        return switch (targetType) {
            case Boolean -> Variant.ofBoolean(toBoolean(rawValue));
            case SByte -> Variant.ofSByte(toBigDecimal(rawValue).byteValueExact());
            case Byte -> Variant.ofByte(ubyte(toBigDecimal(rawValue).intValueExact()));
            case Int16 -> Variant.ofInt16(toBigDecimal(rawValue).shortValueExact());
            case UInt16 -> Variant.ofUInt16(ushort(toBigDecimal(rawValue).intValueExact()));
            case Int32 -> Variant.ofInt32(toBigDecimal(rawValue).intValueExact());
            case UInt32 -> Variant.ofUInt32(uint(toBigDecimal(rawValue).longValueExact()));
            case Int64 -> Variant.ofInt64(toBigDecimal(rawValue).longValueExact());
            case UInt64 -> Variant.ofUInt64(ulong(toBigInteger(rawValue)));
            case Float -> Variant.ofFloat(toBigDecimal(rawValue).floatValue());
            case Double -> Variant.ofDouble(toBigDecimal(rawValue).doubleValue());
            case String -> Variant.ofString(rawValue.toString());
            default -> throw new IllegalArgumentException("Unsupported OPC-UA write dataType: " + targetType.name());
        };
    }

    static OpcUaDataType parseDataType(String raw) {
        for (OpcUaDataType dt : OpcUaDataType.values()) {
            if (dt.name().equalsIgnoreCase(raw.trim())) {
                return dt;
            }
        }
        throw new IllegalArgumentException("Unsupported OPC-UA dataType: " + raw);
    }

    static SecurityPolicy resolveSecurityPolicy(String policyName) {
        if (policyName == null || policyName.isBlank()) {
            return SecurityPolicy.None;
        }
        for (SecurityPolicy policy : SecurityPolicy.values()) {
            if (policy.name().equalsIgnoreCase(policyName.trim())) {
                return policy;
            }
        }
        throw new IllegalArgumentException("Unsupported OPC-UA security policy: " + policyName);
    }

    private static OpcUaTagReadResponse toReadResponse(NodeId nodeId, DataValue dv) {
        StatusCode sc = dv.getStatusCode();
        Variant variant = dv.getValue();
        Object rawValue = (variant == null || variant.isNull()) ? null : variant.getValue();
        String dataType = (variant == null)
                ? null
                : variant.getDataType().map(Enum::name).orElse(rawValue != null ? rawValue.getClass().getSimpleName() : null);

        return new OpcUaTagReadResponse(
                nodeId.toParseableString(),
                unwrapValue(rawValue),
                dataType,
                formatStatusCode(sc),
                sc != null && sc.isGood(),
                toInstant(dv.getSourceTime()),
                toInstant(dv.getServerTime()));
    }

    static Object unwrapValue(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof UByte ub) {
            return ub.intValue();
        }
        if (value instanceof UShort us) {
            return us.intValue();
        }
        if (value instanceof UInteger ui) {
            return ui.longValue();
        }
        if (value instanceof ULong ul) {
            return ul.toBigInteger();
        }
        if (value instanceof DateTime dt) {
            return dt.getJavaInstant();
        }
        return value;
    }

    static String formatStatusCode(StatusCode statusCode) {
        if (statusCode == null) {
            return "Unknown";
        }
        return StatusCodes.lookup(statusCode.getValue())
                .map(pair -> pair[0])
                .orElse(statusCode.toString());
    }

    private static Instant toInstant(DateTime dt) {
        return (dt == null || dt.isNull()) ? null : dt.getJavaInstant();
    }

    private static boolean toBoolean(Object raw) {
        if (raw instanceof Boolean b) {
            return b;
        }
        if (raw instanceof Number n) {
            return n.intValue() != 0;
        }
        String s = raw.toString().trim().toLowerCase();
        if ("true".equals(s) || "1".equals(s)) {
            return true;
        }
        if ("false".equals(s) || "0".equals(s)) {
            return false;
        }
        throw new IllegalArgumentException("Cannot convert value '" + raw + "' to Boolean");
    }

    private static BigDecimal toBigDecimal(Object raw) {
        if (raw instanceof BigDecimal bd) {
            return bd;
        }
        if (raw instanceof Number n) {
            return new BigDecimal(n.toString());
        }
        try {
            return new BigDecimal(raw.toString().trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Cannot convert value '" + raw + "' to a number", e);
        }
    }

    private static BigInteger toBigInteger(Object raw) {
        try {
            return toBigDecimal(raw).toBigIntegerExact();
        } catch (ArithmeticException e) {
            throw new IllegalArgumentException("Value '" + raw + "' must be an integer", e);
        }
    }

    private boolean hasCredentials() {
        return props.username() != null && !props.username().isBlank();
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }

    @PreDestroy
    public synchronized void disconnect() {
        if (client != null) {
            try {
                client.disconnect();
                log.info("Disconnected from Kepware OPC-UA server");
            } catch (Exception e) {
                log.warn("Error disconnecting OPC-UA client: {}", e.getMessage());
            } finally {
                client = null;
                connected = false;
            }
        }
    }
}
