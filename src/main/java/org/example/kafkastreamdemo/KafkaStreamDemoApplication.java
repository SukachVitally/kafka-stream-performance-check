package org.example.kafkastreamdemo;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class KafkaStreamDemoApplication {

    public static void main(String[] args) {
        SpringApplication.run(KafkaStreamDemoApplication.class, args);
    }

}
