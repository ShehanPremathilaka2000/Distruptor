package com.poc.disruptor;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class DisruptorPocApplication {

    public static void main(String[] args) {
        SpringApplication.run(DisruptorPocApplication.class, args);
    }
}
