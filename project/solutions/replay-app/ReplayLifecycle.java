package com.fabian.kafka.replay.solution;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.stereotype.Component;

/**
 * Purpose:
 * - Demonstrates controlling Kafka listener containers via SmartLifecycle.
 * - You can start/stop specific containers on application lifecycle events.
 */
@Component
public class ReplayLifecycle implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(ReplayLifecycle.class);

    private final KafkaListenerEndpointRegistry registry;
    private volatile boolean running = false;

    public ReplayLifecycle(KafkaListenerEndpointRegistry registry) {
        this.registry = registry;
    }

    @Override
    public void start() {
        // Example: auto-start is handled by Spring; this is where you'd wire custom startup sequence if needed.
        running = true;
        log.info("ReplayLifecycle started (containers managed by Spring).");
    }

    @Override
    public void stop() {
        // Example of graceful stop for a specific container id
        var container = registry.getListenerContainer("replay-watermark-demo");
        if (container != null && container.isRunning()) {
            log.info("Stopping container replay-watermark-demo via SmartLifecycle...");
            container.stop(() -> log.info("Container replay-watermark-demo stopped."));
        }
        running = false;
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        // Lower phases start first and stop last; tune if you have multiple lifecycles.
        return 0;
    }

    @Override
    public boolean isAutoStartup() {
        return true;
    }

    @Override
    public void stop(Runnable callback) {
        stop();
        callback.run();
    }
}
