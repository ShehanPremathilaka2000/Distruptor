package com.poc.disruptor.config;

import org.apache.activemq.artemis.core.config.CoreQueueConfiguration;
import org.springframework.boot.autoconfigure.jms.artemis.ArtemisConfigurationCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class ArtemisConfig {

    public static final String ORDER_QUEUE = "order-queue";

    @Bean
    public ArtemisConfigurationCustomizer artemisCustomizer() {
        return configuration -> {
            CoreQueueConfiguration queueConfig = new CoreQueueConfiguration();
            queueConfig.setName(ORDER_QUEUE).setAddress(ORDER_QUEUE).setDurable(true);
            configuration.addQueueConfiguration(queueConfig);
            try {
                configuration.addAcceptorConfiguration("tcp", "tcp://0.0.0.0:61616");
            } catch (Exception e) {
                throw new IllegalStateException("Failed to add TCP acceptor", e);
            }
        };
    }
}
