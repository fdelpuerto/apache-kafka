package com.fabian.kafka.replay.metrics;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Purpose: Estimate processing rate (records/sec) over a short sliding window.
 * Implementation: Count processed records and sample every interval to compute RPS.
 */
@Component
public class ReplayRateTracker {

    private final AtomicLong processedSinceLast = new AtomicLong();
    private final AtomicReference<Double> rps = new AtomicReference<>(Double.NaN);
    private volatile long lastSampleNanos = System.nanoTime();

    /** Call this for every processed record. */
    public void markProcessed(){
        processedSinceLast.incrementAndGet();
    }

    /** Scheduled sampler that updates the RPS every 5 seconds. */
    @Scheduled(fixedRate = 5000)
    public void sample(){
        long now = System.nanoTime();
        long deltaCount = processedSinceLast.getAndSet(0);
        long deltaNanos = Math.max(1, now - lastSampleNanos);
        lastSampleNanos = now;
        double seconds = deltaNanos / 1_000_000_000.0;
        rps.set(deltaCount / seconds);
    }

    public double getRps(){
        return rps.get();
    }
}
