package com.fabian.kafka.live.solution;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class DltConfig {

    @Bean
    DefaultErrorHandler dltHandler(KafkaTemplate<Object, Object> template,
                                  @Value("${app.topics.dlt}") String dlt){
        var recoverer = new DeadLetterPublishingRecoverer(template,
            (record, ex) -> new org.apache.kafka.common.TopicPartition(dlt, record.partition()));
        return new DefaultErrorHandler(recoverer, new FixedBackOff(0L, 0L));
    }

    @Bean
    NewTopic dltTopic(@Value("${app.topics.dlt}") String dlt){
        return new NewTopic(dlt, 3, (short)1);
    }
}
