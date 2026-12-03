package com.fpt.kepware;

import static org.assertj.core.api.Assertions.assertThat;

import com.fpt.kepware.config.MqttProperties;
import com.fpt.kepware.dto.PublishMode;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(properties = {
		"mqtt.enabled=false",
		"influxdb.enabled=false",
		"opcua.enabled=false"
})
class KepwareApplicationTests {

	@Autowired
	private MqttProperties mqttProperties;

	@Test
	void contextLoads() {
		assertThat(mqttProperties.subscriptions())
				.containsExactly(
						MqttProperties.TopicSubscription.of("kepware/cycle", PublishMode.CYCLE),
						MqttProperties.TopicSubscription.of("kepware/onchange", PublishMode.ON_CHANGE));
	}

}
