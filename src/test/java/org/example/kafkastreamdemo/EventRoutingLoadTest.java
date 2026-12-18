package org.example.kafkastreamdemo;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.example.kafkastreamdemo.config.AppProperties;
import org.example.kafkastreamdemo.generator.EventGenerator;
import org.example.kafkastreamdemo.generator.EventGenerator.GenerationResult;
import org.example.kafkastreamdemo.metrics.LatencyStats;
import org.example.kafkastreamdemo.metrics.LatencyTracker;
import org.example.kafkastreamdemo.model.EventType;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Functional load test against a real Kafka broker (Testcontainers).
 * <ol>
 *   <li>Kafka Streams is NOT started with the app ({@code auto-startup=false}).</li>
 *   <li>The test writes N random events (plus a few bad messages) to the input topic.</li>
 *   <li>Kafka Streams is started and works through the whole backlog.</li>
 *   <li>The test checks every event reached the right topic and prints latency and throughput.</li>
 * </ol>
 * Tuning from the command line:
 * <pre>./gradlew test --tests '*EventRoutingLoadTest' -Dload.count=50000 -Dload.handler-delay-ms=0 -Dload.stream-threads=3</pre>
 */
@SpringBootTest(properties = {
        "spring.kafka.streams.auto-startup=false",
        "app.handler.delay-ms=${load.handler-delay-ms:0}",
        "spring.kafka.streams.properties.num.stream.threads=${load.stream-threads:1}",
        "logging.level.org.apache.kafka=WARN",
        "logging.level.org.testcontainers=WARN"
})
@Import(TestcontainersConfiguration.class)
class EventRoutingLoadTest {

    private static final int EVENT_COUNT = Integer.getInteger("load.count", 10_000);
    private static final long TIMEOUT_MS = Long.getLong("load.timeout-ms", 300_000);

    /** Messages the stream cannot handle: they must end up in the dead-letter topic. */
    private static final List<String> BAD_MESSAGES = List.of(
            "this is not json",
            "{\"id\":\"1\",\"type\":\"UNKNOWN_TYPE\",\"createdAt\":0}",
            "{\"id\":\"2\",\"createdAt\":0}",
            "[1, 2, 3]");

    @Autowired EventGenerator generator;
    @Autowired StreamsBuilderFactoryBean streams;
    @Autowired LatencyTracker tracker;
    @Autowired AppProperties properties;
    @Autowired KafkaContainer kafka;

    @Test
    void routesEveryEventToItsTypeTopicAndReportsLatency() {
        // 1. Fixtures: fill the input topic while the stream is stopped
        GenerationResult generated = generator.generate(EVENT_COUNT);
        BAD_MESSAGES.forEach(bad -> generator.sendRaw(UUID.randomUUID().toString(), bad));

        // 2. Start the stream and wait until it has handled every message
        tracker.reset();
        long streamStartMs = System.currentTimeMillis();
        streams.start();
        boolean finished = waitUntil(
                () -> tracker.processedCount() == EVENT_COUNT && tracker.failedCount() == BAD_MESSAGES.size());
        long streamEndMs = System.currentTimeMillis();
        LatencyTracker.Snapshot stats = tracker.snapshot();
        streams.stop();

        assertThat(finished)
                .as("stream handled %d of %d events and %d of %d bad messages within %d ms",
                        tracker.processedCount(), EVENT_COUNT, tracker.failedCount(), BAD_MESSAGES.size(), TIMEOUT_MS)
                .isTrue();

        // 3. Read the output topics back and check every event landed in its type's topic
        Map<String, Long> received = consumeOutputTopics(EVENT_COUNT + BAD_MESSAGES.size());

        printReport(generated, stats, streamStartMs, streamEndMs, received);

        for (EventType type : EventType.values()) {
            assertThat(received.getOrDefault(properties.topics().outputFor(type), 0L))
                    .as("events in %s", properties.topics().outputFor(type))
                    .isEqualTo(generated.countsByType().getOrDefault(type, 0L));
        }
        assertThat(received.getOrDefault(properties.topics().dlq(), 0L)).isEqualTo(BAD_MESSAGES.size());
    }

    private Map<String, Long> consumeOutputTopics(int expectedTotal) {
        List<String> topics = new ArrayList<>();
        for (EventType type : EventType.values()) {
            topics.add(properties.topics().outputFor(type));
        }
        topics.add(properties.topics().dlq());

        Properties config = new Properties();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        config.put(ConsumerConfig.GROUP_ID_CONFIG, "load-test-verifier-" + UUID.randomUUID());
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 5_000);

        Map<String, Long> counts = new HashMap<>();
        long total = 0;
        long deadline = System.currentTimeMillis() + TIMEOUT_MS;
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(topics);
            while (total < expectedTotal && System.currentTimeMillis() < deadline) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                    counts.merge(record.topic(), 1L, Long::sum);
                    total++;
                }
            }
        }
        return counts;
    }

    private static boolean waitUntil(java.util.function.BooleanSupplier condition) {
        long deadline = System.currentTimeMillis() + TIMEOUT_MS;
        while (!condition.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) {
                return false;
            }
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return true;
    }

    private void printReport(GenerationResult generated, LatencyTracker.Snapshot stats,
                             long streamStartMs, long streamEndMs, Map<String, Long> received) {
        long startupMs = stats.firstProcessedAtMs() - streamStartMs;
        long processingMs = Math.max(1, stats.lastProcessedAtMs() - stats.firstProcessedAtMs());
        long totalMs = streamEndMs - streamStartMs;
        double produceRate = generated.count() * 1000.0 / Math.max(1, generated.duration().toMillis());
        double processRate = stats.endToEndMs().count() * 1000.0 / processingMs;

        StringBuilder out = new StringBuilder();
        out.append("\n================ Kafka Streams load test report ================\n");
        out.append("Settings: events=%,d, bad messages=%d, partitions=%d, stream threads=%s, handler delay=%d ms%n"
                .formatted(generated.count(), BAD_MESSAGES.size(), properties.topics().partitions(),
                        System.getProperty("load.stream-threads", "1"), properties.handler().delayMs()));
        out.append("\nDurations\n");
        out.append("  Generating fixtures      : %,8d ms  (%,.0f events/s)%n".formatted(generated.duration().toMillis(), produceRate));
        out.append("  Stream startup           : %,8d ms  (start -> first event handled)%n".formatted(startupMs));
        out.append("  Processing               : %,8d ms  (first -> last event handled)%n".formatted(processingMs));
        out.append("  Stream run in total      : %,8d ms%n".formatted(totalMs));
        out.append("  Throughput               : %,8.0f events/s%n".formatted(processRate));

        out.append("\nEnd-to-end latency, ms (createdAt -> handled; includes time waiting in the input topic)\n");
        appendTable(out, stats.endToEndMsByType(), stats.endToEndMs(), received);
        out.append("\nHandler latency, µs (time spent inside the handler)\n");
        appendTable(out, stats.handlerMicrosByType(), stats.handlerMicros(), received);

        out.append("\nDead-letter topic: %d messages (expected %d)%n"
                .formatted(received.getOrDefault(properties.topics().dlq(), 0L), BAD_MESSAGES.size()));
        out.append("================================================================\n");
        System.out.println(out);
    }

    private void appendTable(StringBuilder out, Map<EventType, LatencyStats> byType, LatencyStats total,
                             Map<String, Long> received) {
        out.append("  %-20s %8s %8s %10s %8s %8s %8s %8s %8s%n"
                .formatted("type", "count", "in topic", "avg", "min", "p50", "p95", "p99", "max"));
        Map<EventType, LatencyStats> ordered = new EnumMap<>(byType);
        ordered.forEach((type, s) -> appendRow(out, type.name(), s,
                received.getOrDefault(properties.topics().outputFor(type), 0L)));
        long totalReceived = ordered.keySet().stream()
                .mapToLong(type -> received.getOrDefault(properties.topics().outputFor(type), 0L)).sum();
        appendRow(out, "ALL", total, totalReceived);
    }

    private static void appendRow(StringBuilder out, String name, LatencyStats s, long inTopic) {
        out.append("  %-20s %,8d %,8d %,10.1f %,8d %,8d %,8d %,8d %,8d%n"
                .formatted(name, s.count(), inTopic, s.avg(), s.min(), s.p50(), s.p95(), s.p99(), s.max()));
    }
}
