package com.rikkacclc.drift.sketch;

import org.apache.datasketches.tdigest.TDigest;
import java.io.Serializable;
import java.nio.ByteBuffer;

/**
 * Wrapper around Apache DataSketches T-Digest.
 * 
 * T-Digest is an adaptive histogram that is extremely accurate at the tails (P99, P99.9),
 * which is critical for financial outlier detection.
 */
public class TDigestSketch implements Serializable {
    
    // We serialize the internal bytes of the TDigest to be Flink State friendly
    private byte[] sketchBytes;
    private long count;

    public TDigestSketch(int compression) {
        TDigest td = TDigest.createDigest(compression);
        this.sketchBytes = serialize(td);
        this.count = 0;
    }

    public void add(double value) {
        TDigest td = deserialize(this.sketchBytes);
        td.add(value);
        this.sketchBytes = serialize(td);
        this.count++;
    }

    public long getCount() {
        return count;
    }

    // Expose quantile query for PSI calculation
    public double[] getQuantiles(double[] ranks) {
        TDigest td = deserialize(this.sketchBytes);
        double[] quantiles = new double[ranks.length];
        for (int i = 0; i < ranks.length; i++) {
            quantiles[i] = td.getQuantile(ranks[i]);
        }
        return quantiles;
    }

    // Helper: Serialize TDigest to byte array
    private byte[] serialize(TDigest td) {
        ByteBuffer buf = ByteBuffer.allocate(td.getSerializedSizeBytes());
        td.asBytes(buf);
        return buf.array();
    }

    // Helper: Deserialize
    private TDigest deserialize(byte[] bytes) {
        return TDigest.heapify(ByteBuffer.wrap(bytes));
    }
}
