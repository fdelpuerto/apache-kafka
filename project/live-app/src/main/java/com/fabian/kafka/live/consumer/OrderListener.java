package com.fabian.kafka.live.consumer;

import com.fabian.kafka.common.model.Order;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Component
public class OrderListener {

    private static final Logger log = LoggerFactory.getLogger(OrderListener.class);

    // TODO(Level 3): Switch to MANUAL ack and simulate failure for odd orderIds
    @KafkaListener(topics = "${app.topics.orders}", containerFactory = "kafkaListenerContainerFactory")
    public void onMessage(@Payload Order order, ConsumerRecord<String, Order> record) {
        log.info("LIVE-CONSUMER key={} partition={} offset={} orderId={} total={}",
                record.key(), record.partition(), record.offset(), order.getOrderId(), order.getTotal());
    }
}
