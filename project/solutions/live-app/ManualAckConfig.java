package com.fabian.kafka.live.solution;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class ManualAckConfig {

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> manualAckFactory(ConsumerFactory<String, Object> cf){
        ConcurrentKafkaListenerContainerFactory<String, Object> f = new ConcurrentKafkaListenerContainerFactory<>();
        f.setConsumerFactory(cf);
        f.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        f.setCommonErrorHandler(new DefaultErrorHandler(new FixedBackOff(500L, 3L)));
        return f;
    }

    // Example usage in listener:
    // @KafkaListener(topics = "...", containerFactory = "manualAckFactory")
    // public void on(ConsumerRecord<String, Object> rec, Acknowledgment ack) {
    //   // simulate error for odd orderIds, else ack.acknowledge();
    // }
}
