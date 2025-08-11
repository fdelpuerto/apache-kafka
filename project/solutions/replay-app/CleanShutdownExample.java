package com.fabian.kafka.replay.solution;

import com.fabian.kafka.replay.metrics.ReplayMetrics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Purpose:
 * - Demonstrates graceful shutdown of a replay listener when watermark is reached.
 * - Shows how to compute remaining records & ETA metrics for Grafana.
 */
@Component
public class CleanShutdownExample {

    private static final Logger log = LoggerFactory.getLogger(CleanShutdownExample.class);

    private final KafkaListenerEndpointRegistry registry;
    private final Map<TopicPartition, Long> watermark;
    private final ConcurrentMap<TopicPartition, Long> highest = new ConcurrentHashMap<>();
    private final ReplayMetrics metrics;

    public CleanShutdownExample(KafkaListenerEndpointRegistry registry,
                                Map<TopicPartition, Long> watermark,
                                ReplayMetrics metrics) {
        this.registry = registry;
        this.watermark = watermark;
        this.metrics = metrics;
    }

    @KafkaListener(topics = "${app.topics.orders}", id = "replay-watermark-demo")
    public void on(ConsumerRecord<String, Object> rec){
        process(rec);

        TopicPartition tp = new TopicPartition(rec.topic(), rec.partition());
        highest.merge(tp, rec.offset(), Math::max);

        // Update metrics
        long remaining = remainingAcrossPartitions();
        metrics.setRemainingRecords(remaining);
        // NOTE: For a real rate, sample processed count over time; here we just leave it for the user to wire.
        // metrics.setProcessingRateRps(...);

        if (reachedAllPartitions()) {
            log.info("Watermark reached on all partitions. Stopping container replay-watermark-demo...");
            var container = registry.getListenerContainer("replay-watermark-demo");
            if (container != null) {
                container.stop(() -> log.info("Replay container stopped gracefully."));
            }
        }
    }

    private void process(ConsumerRecord<String, Object> rec){
        // TODO: business logic (transform, write to sink, etc.)
    }

    private boolean reachedAllPartitions(){
        for (var tp : watermark.keySet()){
            long wm = watermark.get(tp);
            long hp = highest.getOrDefault(tp, -1L);
            if (hp < wm - 1) return false;
        }
        return true;
    }

    private long remainingAcrossPartitions(){
        long sum = 0L;
        for (var tp : watermark.keySet()){
            long wm = watermark.get(tp);
            long hp = highest.getOrDefault(tp, -1L);
            long rem = Math.max(0L, (wm - 1) - hp);
            sum += rem;
        }
        return sum;
    }
}
