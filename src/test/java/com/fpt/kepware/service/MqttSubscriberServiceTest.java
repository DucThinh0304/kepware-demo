package com.fpt.kepware.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import com.fpt.kepware.config.MqttProperties;
import com.fpt.kepware.config.MqttProperties.TopicSubscription;
import com.fpt.kepware.dto.PublishMode;

import org.eclipse.paho.client.mqttv3.IMqttClient;
import org.eclipse.paho.client.mqttv3.IMqttMessageListener;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class MqttSubscriberServiceTest {

    @Test
    void subscribesWithPerTopicListenersAndRoutesTelemetryWithBoundMode() throws Exception {
        IMqttClient mockClient = mock(IMqttClient.class);
        TelemetryProcessingService mockProcessor = mock(TelemetryProcessingService.class);

        MqttProperties props = new MqttProperties(
                false, "tcp://127.0.0.1:1883", "test-client", "", "", 1,
                List.of(
                        TopicSubscription.of("kepware/cycle", PublishMode.CYCLE),
                        new TopicSubscription("kepware/onchange", PublishMode.ON_CHANGE, 2),
                        TopicSubscription.of("plant1/+/events", PublishMode.ON_CHANGE)),
                5000);

        MqttSubscriberService subscriber = new MqttSubscriberService(props, mockProcessor, mockClient);
        subscriber.connectComplete(false, "tcp://127.0.0.1:1883");

        ArgumentCaptor<String[]> topicsCaptor = ArgumentCaptor.forClass(String[].class);
        ArgumentCaptor<int[]> qosCaptor = ArgumentCaptor.forClass(int[].class);
        ArgumentCaptor<IMqttMessageListener[]> listenersCaptor =
                ArgumentCaptor.forClass(IMqttMessageListener[].class);

        verify(mockClient).subscribe(topicsCaptor.capture(), qosCaptor.capture(), listenersCaptor.capture());

        assertThat(topicsCaptor.getValue()).containsExactly("kepware/cycle", "kepware/onchange", "plant1/+/events");
        assertThat(qosCaptor.getValue()).containsExactly(1, 2, 1);

        IMqttMessageListener[] listeners = listenersCaptor.getValue();
        assertThat(listeners).hasSize(3);

        // Trigger each per-topic listener and verify the bound PublishMode is passed to processor
        listeners[0].messageArrived("kepware/cycle", message("{\"v\":1}"));
        listeners[1].messageArrived("kepware/onchange", message("{\"v\":2}"));
        listeners[2].messageArrived("plant1/lineA/events", message("{\"v\":3}"));

        verify(mockProcessor).processMessage(eq("kepware/cycle"), eq(PublishMode.CYCLE), eq("{\"v\":1}"), any(Runnable.class));
        verify(mockProcessor).processMessage(eq("kepware/onchange"), eq(PublishMode.ON_CHANGE), eq("{\"v\":2}"), any(Runnable.class));
        verify(mockProcessor).processMessage(eq("plant1/lineA/events"), eq(PublishMode.ON_CHANGE), eq("{\"v\":3}"), any(Runnable.class));
    }

    @Test
    void supportsDynamicCustomListenersAndSwallowsListenerExceptions() throws Exception {
        IMqttClient mockClient = mock(IMqttClient.class);
        when(mockClient.isConnected()).thenReturn(true);
        TelemetryProcessingService mockProcessor = mock(TelemetryProcessingService.class);

        MqttProperties props = new MqttProperties(
                false, "tcp://127.0.0.1:1883", "test-client", "", "", 1, List.of(), 5000);
        MqttSubscriberService subscriber = new MqttSubscriberService(props, mockProcessor, mockClient);

        List<String> receivedAlarms = new ArrayList<>();
        subscriber.subscribe("kepware/alarms/#", 2, (topic, msg) -> {
            String body = new String(msg.getPayload(), StandardCharsets.UTF_8);
            if ("boom".equals(body)) {
                throw new RuntimeException("simulated handler error");
            }
            receivedAlarms.add(topic + ":" + body);
        });

        ArgumentCaptor<IMqttMessageListener> listenerCaptor = ArgumentCaptor.forClass(IMqttMessageListener.class);
        verify(mockClient).subscribe(eq("kepware/alarms/#"), eq(2), listenerCaptor.capture());

        IMqttMessageListener registered = listenerCaptor.getValue();
        registered.messageArrived("kepware/alarms/motor1", message("overheat"));
        // Exception thrown by custom listener must not escape to Paho
        registered.messageArrived("kepware/alarms/motor1", message("boom"));

        assertThat(receivedAlarms).containsExactly("kepware/alarms/motor1:overheat");
        verify(mockProcessor, never()).processMessage(any(), any(), any(), any());

        assertThat(subscriber.unsubscribe("kepware/alarms/#")).isTrue();
        verify(mockClient).unsubscribe("kepware/alarms/#");
        assertThat(subscriber.unsubscribe("kepware/alarms/#")).isFalse();
    }

    @Test
    void handlesEmptySubscriptionsAndValidatesEntries() throws Exception {
        IMqttClient mockClient = mock(IMqttClient.class);
        MqttProperties props = new MqttProperties(
                false, "tcp://127.0.0.1:1883", "test-client", "", "", 1, null, 5000);
        assertThat(props.subscriptions()).isEmpty();

        MqttSubscriberService subscriber = new MqttSubscriberService(props, null, mockClient);
        subscriber.connectComplete(false, "tcp://127.0.0.1:1883");
        verify(mockClient, never()).subscribe(any(String[].class), any(int[].class), any(IMqttMessageListener[].class));

        assertThatThrownBy(() -> TopicSubscription.of("   ", PublishMode.CYCLE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("topic");

        assertThatThrownBy(() -> new TopicSubscription("kepware/test", PublishMode.CYCLE, 3))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("QoS");
    }

    @Test
    void telemetryMessageIsAckedOnlyWhenWriterRunsAckWhileCustomListenerAcksAfterReturn() throws Exception {
        IMqttClient mockClient = mock(IMqttClient.class);
        when(mockClient.isConnected()).thenReturn(true);
        TelemetryProcessingService mockProcessor = mock(TelemetryProcessingService.class);
        MqttProperties props = new MqttProperties(
                false, "tcp://127.0.0.1:1883", "test-client", "", "", 1,
                List.of(TopicSubscription.of("kepware/cycle", PublishMode.CYCLE)), 5000);
        MqttSubscriberService subscriber = new MqttSubscriberService(props, mockProcessor, mockClient);
        subscriber.connectComplete(false, "tcp://127.0.0.1:1883");

        ArgumentCaptor<IMqttMessageListener[]> listeners = ArgumentCaptor.forClass(IMqttMessageListener[].class);
        verify(mockClient).subscribe(any(String[].class), any(int[].class), listeners.capture());
        MqttMessage telemetry = message("{}");
        telemetry.setId(7);
        listeners.getValue()[0].messageArrived("kepware/cycle", telemetry);

        // Processing returned, but data is not stored yet -> no PUBACK.
        ArgumentCaptor<Runnable> ack = ArgumentCaptor.forClass(Runnable.class);
        verify(mockProcessor).processMessage(eq("kepware/cycle"), eq(PublishMode.CYCLE), eq("{}"), ack.capture());
        verify(mockClient, never()).messageArrivedComplete(anyInt(), anyInt());

        ack.getValue().run(); // writer stored the rows
        verify(mockClient).messageArrivedComplete(7, 1);

        subscriber.subscribe("plant/alarms", 1, (topic, msg) -> { });
        ArgumentCaptor<IMqttMessageListener> custom = ArgumentCaptor.forClass(IMqttMessageListener.class);
        verify(mockClient).subscribe(eq("plant/alarms"), eq(1), custom.capture());
        MqttMessage alarm = message("x");
        alarm.setId(8);
        custom.getValue().messageArrived("plant/alarms", alarm);
        verify(mockClient).messageArrivedComplete(8, 1);
    }

    @Test
    void connectCompleteOffloadsSubscribeOffCallbackThread() throws Exception {
        IMqttClient mockClient = mock(IMqttClient.class);
        TelemetryProcessingService mockProcessor = mock(TelemetryProcessingService.class);
        MqttProperties props = new MqttProperties(
                false, "tcp://127.0.0.1:1883", "test-client", "", "", 1,
                List.of(
                        TopicSubscription.of("kepware/cycle", PublishMode.CYCLE),
                        TopicSubscription.of("kepware/onchange", PublishMode.ON_CHANGE)),
                5000);

        List<Runnable> scheduled = new ArrayList<>();
        MqttSubscriberService subscriber =
                new MqttSubscriberService(props, mockProcessor, mockClient, scheduled::add);

        subscriber.connectComplete(false, "tcp://127.0.0.1:1883");

        verify(mockClient, never()).subscribe(any(String[].class), any(int[].class), any(IMqttMessageListener[].class));
        assertThat(scheduled).hasSize(1);

        scheduled.get(0).run();

        ArgumentCaptor<String[]> topicsCaptor = ArgumentCaptor.forClass(String[].class);
        ArgumentCaptor<int[]> qosCaptor = ArgumentCaptor.forClass(int[].class);
        ArgumentCaptor<IMqttMessageListener[]> listenersCaptor =
                ArgumentCaptor.forClass(IMqttMessageListener[].class);
        verify(mockClient).subscribe(topicsCaptor.capture(), qosCaptor.capture(), listenersCaptor.capture());
        assertThat(topicsCaptor.getValue()).containsExactly("kepware/cycle", "kepware/onchange");
        assertThat(qosCaptor.getValue()).containsExactly(1, 1);
        assertThat(listenersCaptor.getValue()).hasSize(2);
    }

    @Test
    void messageArrivedBeforeSubscribeRoutesToMatchingListenerAndDefersAck() throws Exception {
        IMqttClient mockClient = mock(IMqttClient.class);
        TelemetryProcessingService mockProcessor = mock(TelemetryProcessingService.class);
        MqttProperties props = new MqttProperties(
                false, "tcp://127.0.0.1:1883", "test-client", "", "", 1,
                List.of(
                        TopicSubscription.of("kepware/cycle", PublishMode.CYCLE),
                        TopicSubscription.of("plant1/+/events", PublishMode.ON_CHANGE)),
                5000);

        MqttSubscriberService subscriber =
                new MqttSubscriberService(props, mockProcessor, mockClient, r -> { });

        MqttMessage telemetry = message("{\"v\":1}");
        telemetry.setId(11);
        subscriber.messageArrived("kepware/cycle", telemetry);

        ArgumentCaptor<Runnable> ackCaptor = ArgumentCaptor.forClass(Runnable.class);
        verify(mockProcessor).processMessage(eq("kepware/cycle"), eq(PublishMode.CYCLE), eq("{\"v\":1}"), ackCaptor.capture());
        verify(mockClient, never()).messageArrivedComplete(anyInt(), anyInt());

        ackCaptor.getValue().run();
        verify(mockClient).messageArrivedComplete(11, 1);

        MqttMessage wildcardMsg = message("{\"v\":2}");
        wildcardMsg.setId(12);
        subscriber.messageArrived("plant1/lineA/events", wildcardMsg);
        verify(mockProcessor).processMessage(eq("plant1/lineA/events"), eq(PublishMode.ON_CHANGE), eq("{\"v\":2}"), any(Runnable.class));

        MqttMessage unmatched = message("ignored");
        unmatched.setId(13);
        subscriber.messageArrived("other/topic", unmatched);
        verify(mockClient).messageArrivedComplete(13, 1);
    }

    private static MqttMessage message(String text) {
        return new MqttMessage(text.getBytes(StandardCharsets.UTF_8));
    }
}
