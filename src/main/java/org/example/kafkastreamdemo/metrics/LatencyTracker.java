package org.example.kafkastreamdemo.metrics;

import org.example.kafkastreamdemo.model.EventType;
import org.springframework.stereotype.Component;

import java.util.Arrays;
import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Collects per-event latency samples recorded by the stream handler.
 * <ul>
 *   <li>end-to-end latency (ms): time from the event's {@code createdAt} to the moment it was handled.
 *       It includes the time the event waited in the input topic.</li>
 *   <li>handler latency (µs): time spent inside the handler itself.</li>
 * </ul>
 */
@Component
public class LatencyTracker {

    private final Map<EventType, Samples> endToEndMs = new EnumMap<>(EventType.class);
    private final Map<EventType, Samples> handlerMicros = new EnumMap<>(EventType.class);
    private final LongAdder failed = new LongAdder();
    private final AtomicLong firstProcessedAt = new AtomicLong(Long.MAX_VALUE);
    private final AtomicLong lastProcessedAt = new AtomicLong(0);

    public LatencyTracker() {
        for (EventType type : EventType.values()) {
            endToEndMs.put(type, new Samples());
            handlerMicros.put(type, new Samples());
        }
    }

    public void recordSuccess(EventType type, long endToEndLatencyMs, long handlerLatencyMicros, long processedAtMs) {
        endToEndMs.get(type).add(endToEndLatencyMs);
        handlerMicros.get(type).add(handlerLatencyMicros);
        firstProcessedAt.accumulateAndGet(processedAtMs, Math::min);
        lastProcessedAt.accumulateAndGet(processedAtMs, Math::max);
    }

    public void recordFailure() {
        failed.increment();
    }

    public long processedCount() {
        return endToEndMs.values().stream().mapToLong(Samples::size).sum();
    }

    public long failedCount() {
        return failed.sum();
    }

    public void reset() {
        endToEndMs.values().forEach(Samples::clear);
        handlerMicros.values().forEach(Samples::clear);
        failed.reset();
        firstProcessedAt.set(Long.MAX_VALUE);
        lastProcessedAt.set(0);
    }

    public Snapshot snapshot() {
        Map<EventType, LatencyStats> e2e = new EnumMap<>(EventType.class);
        Map<EventType, LatencyStats> handler = new EnumMap<>(EventType.class);
        long[][] allE2e = new long[EventType.values().length][];
        long[][] allHandler = new long[EventType.values().length][];
        for (EventType type : EventType.values()) {
            long[] e = endToEndMs.get(type).toArray();
            long[] h = handlerMicros.get(type).toArray();
            e2e.put(type, LatencyStats.of(e));
            handler.put(type, LatencyStats.of(h));
            allE2e[type.ordinal()] = e;
            allHandler[type.ordinal()] = h;
        }
        long first = firstProcessedAt.get();
        return new Snapshot(
                e2e,
                handler,
                LatencyStats.of(concat(allE2e)),
                LatencyStats.of(concat(allHandler)),
                failed.sum(),
                first == Long.MAX_VALUE ? 0 : first,
                lastProcessedAt.get());
    }

    private static long[] concat(long[][] arrays) {
        return Arrays.stream(arrays).flatMapToLong(Arrays::stream).toArray();
    }

    public record Snapshot(
            Map<EventType, LatencyStats> endToEndMsByType,
            Map<EventType, LatencyStats> handlerMicrosByType,
            LatencyStats endToEndMs,
            LatencyStats handlerMicros,
            long failed,
            long firstProcessedAtMs,
            long lastProcessedAtMs) {
    }

    /** A growable array of longs, safe to use from several stream threads. */
    private static final class Samples {
        private long[] values = new long[1024];
        private int size;

        synchronized void add(long value) {
            if (size == values.length) {
                values = Arrays.copyOf(values, size * 2);
            }
            values[size++] = value;
        }

        synchronized int size() {
            return size;
        }

        synchronized long[] toArray() {
            return Arrays.copyOf(values, size);
        }

        synchronized void clear() {
            values = new long[1024];
            size = 0;
        }
    }
}
