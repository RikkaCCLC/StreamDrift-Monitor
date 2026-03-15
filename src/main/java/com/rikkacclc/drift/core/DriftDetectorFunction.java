package com.rikkacclc.drift.core;

import com.rikkacclc.drift.sketch.TDigestSketch;
import com.rikkacclc.drift.math.DivergenceStats;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * The Core Operator.
 * 
 * Uses T-Digest sketches to maintain approximate distributions of streaming data.
 * Compares current window distribution against a baseline (reference) distribution.
 */
public class DriftDetectorFunction extends KeyedProcessFunction<String, Tuple3<String, String, Double>, String> {

    // State to hold the sketch of the current window
    private transient ValueState<TDigestSketch> currentWindowSketch;
    
    // State to hold the baseline sketch (e.g., training data distribution)
    private transient ValueState<TDigestSketch> baselineSketch;
    
    // Configuration
    private static final int WINDOW_SIZE = 1000;
    private static final double PSI_THRESHOLD = 0.25;

    @Override
    public void open(Configuration parameters) {
        ValueStateDescriptor<TDigestSketch> currentDesc = new ValueStateDescriptor<>(
            "currentSketch", TDigestSketch.class);
        currentWindowSketch = getRuntimeContext().getState(currentDesc);

        ValueStateDescriptor<TDigestSketch> baselineDesc = new ValueStateDescriptor<>(
            "baselineSketch", TDigestSketch.class);
        baselineSketch = getRuntimeContext().getState(baselineDesc);
    }

    @Override
    public void processElement(
            Tuple3<String, String, Double> value,
            Context ctx,
            Collector<String> out) throws Exception {

        // 1. Initialize states if empty
        TDigestSketch current = currentWindowSketch.value();
        if (current == null) {
            current = new TDigestSketch(100); // compression = 100
        }

        TDigestSketch baseline = baselineSketch.value();
        if (baseline == null) {
            // In reality, this should be loaded from an external model registry
            // For demo, we treat the first 1000 items as baseline
            baseline = new TDigestSketch(100);
            baselineSketch.update(baseline);
        }

        // 2. Update Sketch
        // If we are still building baseline
        if (baseline.getCount() < WINDOW_SIZE) {
            baseline.add(value.f2);
            baselineSketch.update(baseline);
            return;
        }

        // Add to current window
        current.add(value.f2);
        
        // 3. Trigger Detection every WINDOW_SIZE elements
        if (current.getCount() >= WINDOW_SIZE) {
            // Calculate PSI (Population Stability Index)
            double psi = DivergenceStats.calculatePSI(baseline, current);
            
            if (psi > PSI_THRESHOLD) {
                String alert = String.format(
                    "🚨 DRIFT DETECTED! Model: %s, Feature: %s, PSI: %.4f (Threshold: %.2f)",
                    value.f0, value.f1, psi, PSI_THRESHOLD
                );
                out.collect(alert);
            } else {
                // out.collect("✅ Feature Stable. PSI: " + psi);
            }

            // Reset current window (Tumbling Window logic)
            // In advanced version, we could use Sliding Window
            currentWindowSketch.update(new TDigestSketch(100));
        } else {
            currentWindowSketch.update(current);
        }
    }
}
