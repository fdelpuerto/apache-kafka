package com.fabian.kafka.replay.consumer;

import com.fabian.kafka.replay.metrics.ReplayMetrics;
import com.fabian.kafka.replay.metrics.ReplayRateTracker;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Purpose:
 * - Show how to update ETA from inside a replay listener using ReplayRateTracker (RPS) + remaining records.
 * - This is an example; adapt to your watermark tracking implementation.
 */
@Component
public class ReplayWithEtaExample {

    private static final Logger log = LoggerFactory.getLogger(ReplayWithEtaExample.class);

    private final Map<TopicPartition, Long> watermark;
    private final ConcurrentMap<TopicPartition, Long> highest = new ConcurrentHashMap<>();
    private final ReplayRateTracker rateTracker;
    private final ReplayMetrics metrics;

    public ReplayWithEtaExample(Map<TopicPartition, Long> watermark,
                                ReplayRateTracker rateTracker,
                                ReplayMetrics metrics) {
        this.watermark = watermark;
        this.rateTracker = rateTracker;
        this.metrics = metrics;
    }

    @KafkaListener(topics = "${app.topics.orders}", id = "replay-eta-example", autoStartup = "false")
    public void on(ConsumerRecord<String, Object> rec){
        // business processing...
        rateTracker.markProcessed();

        TopicPartition tp = new TopicPartition(rec.topic(), rec.partition());
        highest.merge(tp, rec.offset(), Math::max);

        long remaining = remainingAcrossPartitions();
        metrics.setRemainingRecords(remaining);
        metrics.setProcessingRateRps(rateTracker.getRps());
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
