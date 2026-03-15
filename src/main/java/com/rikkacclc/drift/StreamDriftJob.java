package com.rikkacclc.drift;

import com.rikkacclc.drift.core.DriftDetectorFunction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.SourceFunction;

import java.util.Random;

/**
 * Main Entry Point for StreamDrift-Monitor.
 * 
 * Simulates a stream of Model Inference Events and detects drift in real-time.
 */
public class StreamDriftJob {

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 1. Simulate Input Stream: <ModelID, FeatureName, FeatureValue>
        DataStream<Tuple3<String, String, Double>> featureStream = env.addSource(new SimulatedFeatureSource());

        // 2. KeyBy ModelID + FeatureName to monitor each feature independently
        featureStream
            .keyBy(t -> t.f0 + "_" + t.f1)
            .process(new DriftDetectorFunction())
            .name("DriftDetector")
            .print(); // In production, this would go to Kafka/AlertManager

        env.execute("StreamDrift-Monitor Job");
    }

    /**
     * Simulates drifting data.
     * Initially Normal Distribution (Mean=0, Std=1).
     * After 1000 events, drifts to (Mean=2, Std=1.5).
     */
    public static class SimulatedFeatureSource implements SourceFunction<Tuple3<String, String, Double>> {
        private volatile boolean isRunning = true;
        private final Random random = new Random();

        @Override
        public void run(SourceContext<Tuple3<String, String, Double>> ctx) throws Exception {
            long count = 0;
            while (isRunning) {
                double value;
                // Simulate Concept Drift
                if (count < 10000) {
                    value = random.nextGaussian(); // Normal: N(0, 1)
                } else {
                    value = random.nextGaussian() * 1.5 + 2.0; // Drifted: N(2, 1.5)
                }

                ctx.collect(Tuple3.of("model_v1", "user_age_normalized", value));
                count++;
                Thread.sleep(1); // High throughput simulation
            }
        }

        @Override
        public void cancel() {
            isRunning = false;
        }
    }
}
