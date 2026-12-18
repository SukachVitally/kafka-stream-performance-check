package org.example.kafkastreamdemo;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

@SpringBootTest
@Import(TestcontainersConfiguration.class)
class KafkaStreamDemoApplicationTests {

    @Test
    void contextLoads() {
    }

}
