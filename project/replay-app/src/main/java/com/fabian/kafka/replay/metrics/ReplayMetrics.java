package com.fabian.kafka.replay.metrics;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicReference;
import java.util.function.DoubleSupplier;

/**
 * Exposes replay ETA to Prometheus/Grafana.
 * Purpose: Estimate time remaining to reach the watermark.
 * - Update remainingRecords via setRemainingRecords(...)
 * - Update processingRateRps via setProcessingRateRps(...)
 * ETA (seconds) = remainingRecords / max(processingRateRps, epsilon)
 */
@Component
public class ReplayMetrics {

    private final AtomicReference<Double> remainingRecords = new AtomicReference<>(Double.NaN);
    private final AtomicReference<Double> processingRateRps = new AtomicReference<>(Double.NaN);

    public ReplayMetrics(MeterRegistry registry){
        Gauge.builder("replay_eta_seconds", (DoubleSupplier) this::getEtaSeconds)
                .description("Estimated seconds to finish replay (reach watermark)")
                .register(registry);
        Gauge.builder("replay_remaining_records", () -> safe(remainingRecords.get()))
                .description("Remaining records until watermark across all partitions")
                .register(registry);
        Gauge.builder("replay_processing_rate_rps", () -> safe(processingRateRps.get()))
                .description("Observed processing rate (records per second)")
                .register(registry);
    }

    private static double safe(Double v){
        if (v == null || v.isNaN() || v.isInfinite()) return Double.NaN;
        return v;
    }

    public void setRemainingRecords(double remaining){
        this.remainingRecords.set(remaining);
    }

    public void setProcessingRateRps(double rps){
        this.processingRateRps.set(rps);
    }

    public double getEtaSeconds(){
        double rem = safe(remainingRecords.get());
        double rps = safe(processingRateRps.get());
        if (Double.isNaN(rem) || Double.isNaN(rps) || rps <= 0.0) return Double.NaN;
        return rem / rps;
    }
}
