package com.fpt.kepware;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fpt.kepware.config.MqttProperties;
import com.fpt.kepware.dto.PublishMode;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

@SpringBootTest(properties = {
		"mqtt.enabled=false",
		"influxdb.enabled=false",
		"opcua.enabled=false"
})
class KepwareApplicationTests {

	@Autowired
	private MqttProperties mqttProperties;

	@Autowired
	private WebApplicationContext webApplicationContext;

	@Test
	void contextLoads() {
		assertThat(mqttProperties.subscriptions())
				.containsExactly(
						MqttProperties.TopicSubscription.of("kepware/cycle", PublishMode.CYCLE),
						MqttProperties.TopicSubscription.of("kepware/onchange", PublishMode.ON_CHANGE));
	}

	@Test
	void servesStaticTelemetryExplorerAssets() throws Exception {
		MockMvc mockMvc = MockMvcBuilders.webAppContextSetup(webApplicationContext).build();

		mockMvc.perform(get("/index.html"))
				.andExpect(status().isOk())
				.andExpect(content().string(org.hamcrest.Matchers.containsString("Kepware InfluxDB 3 Explorer")));

		mockMvc.perform(get("/styles.css"))
				.andExpect(status().isOk())
				.andExpect(content().string(org.hamcrest.Matchers.containsString("--primary")));

		mockMvc.perform(get("/app.js"))
				.andExpect(status().isOk())
				.andExpect(content().string(org.hamcrest.Matchers.containsString("/api/telemetry/query")));
	}

}
