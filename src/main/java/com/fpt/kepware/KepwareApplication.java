package com.fpt.kepware;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class KepwareApplication {

	public static void main(String[] args) {
		SpringApplication.run(KepwareApplication.class, args);
	}

}
