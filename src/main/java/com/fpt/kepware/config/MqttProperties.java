package com.fpt.kepware.config;

import java.util.List;

import com.fpt.kepware.dto.PublishMode;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "mqtt")
public record MqttProperties(
        boolean enabled,
        String brokerUrl,
        String clientId,
        String username,
        String password,
        int qos,
        List<TopicSubscription> subscriptions,
        long reconnectDelayMs
) {
    public MqttProperties {
        subscriptions = subscriptions == null ? List.of() : List.copyOf(subscriptions);
    }

    public record TopicSubscription(
            String topic,
            PublishMode mode,
            Integer qos
    ) {
        public TopicSubscription {
            if (topic == null || topic.isBlank()) {
                throw new IllegalArgumentException("MQTT subscription topic must not be blank");
            }
            topic = topic.trim();
            mode = mode == null ? PublishMode.CYCLE : mode;
            if (qos != null && (qos < 0 || qos > 2)) {
                throw new IllegalArgumentException("MQTT QoS must be 0, 1, or 2");
            }
        }

        public static TopicSubscription of(String topic, PublishMode mode) {
            return new TopicSubscription(topic, mode, null);
        }

        public int effectiveQos(int defaultQos) {
            return qos != null ? qos : defaultQos;
        }
    }
}
