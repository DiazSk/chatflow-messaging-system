package com.chatflow.processor;

import com.chatflow.common.ChatEvent;
import com.chatflow.common.Topics;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Kafka refuses to record a consumer's progress, as it does while too few brokers are up, and no new
 * message follows. The consumer must report again by itself.
 */
class ProgressReportTest {

    private static final TopicPartition PARTITION = new TopicPartition(Topics.EVENTS, 0);

    @Test
    void historyReportsAgain() throws Exception {
        reportsAgain(kafka -> new EventConsumer(kafka, Topics.EVENTS, ChatEvent::fromJson, events -> { }, record -> { }));
    }

    @Test
    void countersReportAgain() throws Exception {
        Stack.REDIS.flushAll();
        try {
            reportsAgain(kafka -> new Counters(kafka, Stack.REDIS));
        } finally {
            Stack.REDIS.flushAll();
        }
    }

    @Test
    void countersReportWhatWasCountedBeforeARestart() throws Exception {
        Stack.REDIS.flushAll();
        Stack.REDIS.hset(Counters.OFFSETS, "0", "1"); // counted, then stopped before Kafka was told
        try {
            reportsAgain(kafka -> new Counters(kafka, Stack.REDIS));
            assertNull(Stack.REDIS.zscore(Counters.ROOMS, "1"), "counted twice");
        } finally {
            Stack.REDIS.flushAll();
        }
    }

    private static <C extends Runnable & AutoCloseable> void reportsAgain(Function<Consumer<byte[], byte[]>, C> create) throws Exception {
        RefusesOnce kafka = new RefusesOnce();
        kafka.schedulePollTask(() -> {
            kafka.rebalance(List.of(PARTITION));
            kafka.updateBeginningOffsets(Map.of(PARTITION, 0L));
        });
        // In the next poll: counters read the first one again, and this fake hands out a record only once.
        kafka.schedulePollTask(() -> {
            byte[] event = new ChatEvent(UUID.randomUUID(), null, 1, 1, "alice", "hi", "TEXT", 1, 1).toJson().getBytes(StandardCharsets.UTF_8);
            kafka.addRecord(new ConsumerRecord<>(Topics.EVENTS, 0, 0, null, event));
        });
        try (var running = new Stack.Running("reports-again", create.apply(kafka))) {
            Stack.waitFor("progress to be reported", Duration.ofSeconds(5), () -> {
                OffsetAndMetadata reported = kafka.committed(Set.of(PARTITION)).get(PARTITION);
                return reported != null && reported.offset() == 1;
            });
            assertTrue(kafka.refused, "the first report was meant to fail");
        }
    }

    private static final class RefusesOnce extends MockConsumer<byte[], byte[]> {
        private volatile boolean refused;

        RefusesOnce() {
            super("earliest");
        }

        @Override
        public synchronized void commitSync(Map<TopicPartition, OffsetAndMetadata> offsets) {
            if (!refused) {
                refused = true;
                throw new TimeoutException("not enough brokers");
            }
            super.commitSync(offsets);
        }
    }
}
