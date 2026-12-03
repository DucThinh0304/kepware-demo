package com.fpt.kepware.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.Unsigned.ushort;

import com.fpt.kepware.config.OpcUaProperties;

import org.eclipse.milo.opcua.stack.core.OpcUaDataType;
import org.eclipse.milo.opcua.stack.core.StatusCodes;
import org.eclipse.milo.opcua.stack.core.security.SecurityPolicy;
import org.eclipse.milo.opcua.stack.core.types.builtin.NodeId;
import org.eclipse.milo.opcua.stack.core.types.builtin.StatusCode;
import org.eclipse.milo.opcua.stack.core.types.builtin.Variant;
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.UInteger;
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.UShort;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class OpcUaClientServiceTest {

    private OpcUaClientService service;

    @BeforeEach
    void setUp() {
        OpcUaProperties props = new OpcUaProperties(
                false, "opc.tcp://127.0.0.1:49320", "None", "", "", 2, 5000);
        service = new OpcUaClientService(props);
    }

    @Test
    void resolvesNodeIdFromFullNodeIdShortPathOrParts() {
        NodeId full = service.resolveNodeId("ns=2;s=DemoChannel.Device1.Sensors.Tag01_Temperature", null, null, null);
        assertThat(full.toParseableString()).isEqualTo("ns=2;s=DemoChannel.Device1.Sensors.Tag01_Temperature");

        NodeId shorthand = service.resolveNodeId("DemoChannel.Device1.Sensors.Tag04_MotorSpeed", null, null, null);
        assertThat(shorthand.toParseableString()).isEqualTo("ns=2;s=DemoChannel.Device1.Sensors.Tag04_MotorSpeed");

        NodeId fromParts = service.resolveNodeId(null, "DemoChannel", "Device1", "Sensors.Tag04_MotorSpeed");
        assertThat(fromParts.toParseableString()).isEqualTo("ns=2;s=DemoChannel.Device1.Sensors.Tag04_MotorSpeed");

        NodeId enabledNode = service.assetEnabledNodeId("DemoChannel", "Device1");
        assertThat(enabledNode.toParseableString()).isEqualTo("ns=2;s=DemoChannel.Device1._System._Enabled");
    }

    @Test
    void rejectsMissingNodeIdParameters() {
        assertThatThrownBy(() -> service.resolveNodeId(null, "DemoChannel", "Device1", null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("nodeId");

        assertThatThrownBy(() -> service.assetEnabledNodeId("DemoChannel", " "))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("assetName");
    }

    @Test
    void coercesJsonValuesIntoExactMiloVariantTypes() {
        Variant u16 = OpcUaClientService.toVariant(1500, OpcUaDataType.UInt16);
        assertThat(u16.getValue()).isInstanceOf(UShort.class);
        assertThat(OpcUaClientService.unwrapValue(u16.getValue())).isEqualTo(1500);

        Variant u32 = OpcUaClientService.toVariant("42000", OpcUaDataType.UInt32);
        assertThat(u32.getValue()).isInstanceOf(UInteger.class);
        assertThat(OpcUaClientService.unwrapValue(u32.getValue())).isEqualTo(42000L);

        Variant f32 = OpcUaClientService.toVariant(36.5, OpcUaDataType.Float);
        assertThat(f32.getValue()).isEqualTo(36.5f);

        Variant bool = OpcUaClientService.toVariant("false", OpcUaDataType.Boolean);
        assertThat(bool.getValue()).isEqualTo(Boolean.FALSE);

        assertThat(OpcUaClientService.unwrapValue(ushort(25))).isEqualTo(25);
        assertThat(OpcUaClientService.formatStatusCode(StatusCode.GOOD)).isEqualTo("Good");
        assertThat(OpcUaClientService.formatStatusCode(new StatusCode(StatusCodes.Bad_NodeIdUnknown)))
                .isEqualTo("Bad_NodeIdUnknown");
    }

    @Test
    void resolvesSecurityPolicyAndRejectsUnsupportedValues() {
        assertThat(OpcUaClientService.resolveSecurityPolicy("None")).isEqualTo(SecurityPolicy.None);
        assertThat(OpcUaClientService.resolveSecurityPolicy("basic256sha256")).isEqualTo(SecurityPolicy.Basic256Sha256);

        assertThatThrownBy(() -> OpcUaClientService.resolveSecurityPolicy("InvalidPolicy"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("security policy");

        assertThatThrownBy(() -> OpcUaClientService.toVariant("not-a-bool", OpcUaDataType.Boolean))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Boolean");
    }
}
