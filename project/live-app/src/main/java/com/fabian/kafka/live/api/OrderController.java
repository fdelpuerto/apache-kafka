package com.fabian.kafka.live.api;

import com.fabian.kafka.common.model.Order;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.util.Map;

@RestController
@RequestMapping("/orders")
public class OrderController {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String topic;

    public OrderController(KafkaTemplate<String, Object> kafkaTemplate,
                           @Value("${app.topics.orders}") String topic) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
    }

    @PostMapping
    public Map<String, Object> publish(@RequestBody Order order){
        // TODO(Level 1): ensure customerId is the key for partitioning
        ProducerRecord<String, Object> rec = new ProducerRecord<>(topic, order.getCustomerId(), order);
        kafkaTemplate.send(rec);
        return Map.of("status", "sent", "orderId", order.getOrderId());
    }

    @PostMapping("/demo")
    public Map<String, Object> demo(@RequestParam String customerId, @RequestParam BigDecimal total){
        Order o = Order.of(customerId, total);
        kafkaTemplate.send(topic, o.getCustomerId(), o);
        return Map.of("status", "sent", "orderId", o.getOrderId());
    }
}
