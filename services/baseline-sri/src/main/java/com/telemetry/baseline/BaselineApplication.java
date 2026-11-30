package com.telemetry.baseline;

import com.telemetry.baseline.config.BaselineProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

/** Baseline B0, the synchronous reference implementation of spec 13.3 (ADR-0016). Frozen after week 7. */
@SpringBootApplication
@EnableConfigurationProperties(BaselineProperties.class)
public class BaselineApplication {

    public static void main(String[] args) {
        SpringApplication.run(BaselineApplication.class, args);
    }
}
