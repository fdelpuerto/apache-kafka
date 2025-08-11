package com.fabian.kafka.replay.consumer;

import com.fabian.kafka.common.model.Order;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.ConsumerSeekAware;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Component
public class ReplayListener implements ConsumerSeekAware {
    private static final Logger log = LoggerFactory.getLogger(ReplayListener.class);

    @Value("${app.replay.startTimestamp:}")
    private String startTimestamp;

    @Override
    public void onPartitionsAssigned(Map<TopicPartition, Long> assignments, ConsumerSeekCallback callback) {
        // TODO(Level 3/9): If startTimestamp provided, compute offsetsForTimes and seek
        if (startTimestamp != null && !startTimestamp.isBlank()) {
            long ts = Instant.parse(startTimestamp).toEpochMilli();
            Map<TopicPartition, Long> query = new HashMap<>();
            assignments.keySet().forEach(tp -> query.put(tp, ts));
            // We can't access the consumer here, so leave as exercise to use a rebalance listener bean.
            log.info("Partitions assigned: {} (timestamp seek pending as exercise)", assignments.keySet());
        } else {
            log.info("Partitions assigned: {}", assignments.keySet());
        }
    }

    @KafkaListener(topics = "${app.topics.orders}", containerFactory = "kafkaListenerContainerFactory")
    public void onMessage(Order order, ConsumerRecord<String, Order> record) {
        log.info("REPLAY-CONSUMER key={} partition={} offset={} orderId={} total={}",
                record.key(), record.partition(), record.offset(), order.getOrderId(), order.getTotal());
        // TODO(Level 3/8): Transform and emit to app.topics.replayOutput (requires producer bean)
    }
}
