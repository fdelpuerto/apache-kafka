package com.fabian.kafka.replay.solution;

import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.stream.Collectors;

@Configuration
class WatermarkBeans {

    @Bean
    public AdminClient adminClient(@Value("${spring.kafka.bootstrap-servers}") String bootstrap) {
        return AdminClient.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap));
    }

    @Bean
    public Map<TopicPartition, Long> replayWatermark(AdminClient admin,
                                                     @Value("${app.topics.orders}") String topic) throws Exception {
        var desc = admin.describeTopics(List.of(topic)).allTopicNames().get();
        var parts = desc.get(topic).partitions();
        var tps = parts.stream().map(p -> new TopicPartition(topic, p.partition())).toList();
        Map<TopicPartition, OffsetSpec> req = tps.stream()
                .collect(Collectors.toMap(tp -> tp, tp -> OffsetSpec.latest()));
        var res = admin.listOffsets(req).all().get();
        Map<TopicPartition, Long> wm = new HashMap<>();
        res.forEach((tp, info) -> wm.put(tp, info.offset()));
        return wm;
    }
}

@Component
class WatermarkMergeSolution {

    private final Map<TopicPartition, Long> watermark;
    private final ConcurrentMap<TopicPartition, Long> highest = new ConcurrentHashMap<>();

    public WatermarkMergeSolution(Map<TopicPartition, Long> watermark) {
        this.watermark = watermark;
    }

    @KafkaListener(topics = "${app.topics.orders}", id = "replay-watermark-demo")
    public void on(ConsumerRecord<String, Object> rec) {
        // TODO: business processing
        TopicPartition tp = new TopicPartition(rec.topic(), rec.partition());
        highest.merge(tp, rec.offset(), Math::max);
        if (reachedAllPartitions()) {
            // TODO: shutdown this listener/container gracefully
            // e.g., publish an application event to stop the container
        }
    }

    private boolean reachedAllPartitions() {
        for (var tp : watermark.keySet()) {
            long wm = watermark.get(tp);
            long hp = highest.getOrDefault(tp, -1L);
            // endOffsets -> next offset; consume until wm-1
            if (hp < wm - 1) return false;
        }
        return true;
    }
}
