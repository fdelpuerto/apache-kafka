package com.fabian.kafka.mirror;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class MirrorReplayApplication {
    public static void main(String[] args) {
        SpringApplication.run(MirrorReplayApplication.class, args);
    }
}
