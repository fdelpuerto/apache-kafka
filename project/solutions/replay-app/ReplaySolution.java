package com.fabian.kafka.replay.solution;

import com.fabian.kafka.common.model.Order;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.adapter.RecordFilterStrategy;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

@Configuration
class ReplayBeans {
    @Bean
    ConsumerAwareRebalanceListener timestampSeek(@Value("${app.replay.startTimestamp:}") String ts){
        return new ConsumerAwareRebalanceListener(){
            @Override
            public void onPartitionsAssigned(Consumer<?, ?> consumer, java.util.Collection<TopicPartition> partitions) {
                if (ts != null && !ts.isBlank()){
                    long t = Instant.parse(ts).toEpochMilli();
                    Map<TopicPartition, Long> query = new HashMap<>();
                    partitions.forEach(tp -> query.put(tp, t));
                    Map<TopicPartition, OffsetAndTimestamp> result = consumer.offsetsForTimes(query);
                    result.forEach((tp, oat) -> {
                        if (oat != null) consumer.seek(tp, oat.offset());
                    });
                }
            }
        };
    }
}

@Component
class ReplayProcessor {

    private final KafkaTemplate<String, Object> template;
    private final String outTopic;

    public ReplayProcessor(KafkaTemplate<String, Object> template,
                           @Value("${app.topics.replayOutput}") String outTopic) {
        this.template = template;
        this.outTopic = outTopic;
    }

    @KafkaListener(topics = "${app.topics.orders}")
    public void on(Order order) {
        // simple transform example
        template.send(outTopic, order.getCustomerId(), order);
    }
}
