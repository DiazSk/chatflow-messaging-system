package com.chatflow.processor;

import com.chatflow.common.ChatEvent;
import com.chatflow.common.KafkaClients;
import com.chatflow.common.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Hands every event in Kafka to a handler. Kafka is told a batch is done only after the handler
 * has finished it, so a crash at any point means some events are handled again, never skipped.
 */
public final class EventConsumer implements Runnable, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(EventConsumer.class);
    private static final long FIRST_RETRY_MS = 500;
    private static final long MAX_RETRY_MS = 2_000; // everyone's live messages wait this out too
    static final Duration COMMIT_WITHIN = Duration.ofSeconds(5); // default 60 s, with nothing handled meanwhile

    private final String topic;
    private final Function<String, ChatEvent> reader;
    private final Consumer<List<ChatEvent>> handler;
    private final Consumer<ConsumerRecord<byte[], byte[]>> unreadable;
    private final org.apache.kafka.clients.consumer.Consumer<byte[], byte[]> consumer;
    private boolean commitFailed;

    /**
     * @param handler    returns only when all given events are done; may be given the same event twice
     * @param unreadable takes records that are not events, after the rest of their batch is done
     */
    public EventConsumer(String bootstrapServers, String groupId, Consumer<List<ChatEvent>> handler,
                         Consumer<ConsumerRecord<byte[], byte[]>> unreadable) {
        this(bootstrapServers, groupId, Topics.EVENTS, ChatEvent::fromJson, handler, unreadable);
    }

    /** @param reader turns a record of this topic into an event, or throws */
    EventConsumer(String bootstrapServers, String groupId, String topic, Function<String, ChatEvent> reader,
                  Consumer<List<ChatEvent>> handler, Consumer<ConsumerRecord<byte[], byte[]>> unreadable) {
        this(new KafkaConsumer<>(KafkaClients.config(bootstrapServers, Map.of(
                "group.id", groupId,
                "enable.auto.commit", false,
                "auto.offset.reset", "earliest",
                // How long a crashed consumer's partitions wait before another one gets them (default 45 s).
                "session.timeout.ms", 10_000,
                "max.poll.records", 500)), new ByteArrayDeserializer(), new ByteArrayDeserializer()),
                topic, reader, handler, unreadable);
    }

    EventConsumer(org.apache.kafka.clients.consumer.Consumer<byte[], byte[]> consumer, String topic,
                  Function<String, ChatEvent> reader, Consumer<List<ChatEvent>> handler,
                  Consumer<ConsumerRecord<byte[], byte[]>> unreadable) {
        this.consumer = consumer;
        this.topic = topic;
        this.reader = reader;
        this.handler = handler;
        this.unreadable = unreadable;
    }

    /** Runs until {@link #close()}. */
    @Override
    public void run() {
        long retryMs = FIRST_RETRY_MS;
        try (consumer) {
            consumer.subscribe(List.of(topic));
            while (true) {
                ConsumerRecords<byte[], byte[]> records = consumer.poll(Duration.ofSeconds(1));
                if (records.isEmpty()) {
                    // The next batch would make up for it, but there may not be one for hours. Until then
                    // the API would believe these events are not stored, and refuse to answer.
                    if (commitFailed) commit();
                    continue;
                }
                try {
                    process(records);
                    retryMs = FIRST_RETRY_MS;
                } catch (RuntimeException e) {
                    // Nothing is skipped: one batch that fails holds up the ones behind it.
                    LOG.warn("Could not handle {} events, retrying in {} ms: {}", records.count(), retryMs, e.toString());
                    rewind(records);
                    Thread.sleep(retryMs);
                    retryMs = Math.min(retryMs * 2, MAX_RETRY_MS);
                    continue;
                }
                commit();
            }
        } catch (WakeupException closing) {
            // close() was called
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void process(ConsumerRecords<byte[], byte[]> records) {
        List<ChatEvent> events = new ArrayList<>(records.count());
        List<ConsumerRecord<byte[], byte[]>> others = new ArrayList<>();
        for (ConsumerRecord<byte[], byte[]> record : records) {
            try {
                events.add(reader.apply(new String(record.value(), StandardCharsets.UTF_8)));
            } catch (RuntimeException e) {
                LOG.warn("Unreadable record at {}-{} offset {}: {}", record.topic(), record.partition(), record.offset(), e.toString());
                others.add(record);
            }
        }
        handler.accept(events);
        others.forEach(unreadable); // last, so retries during an outage set aside no extra copies
    }

    private void rewind(ConsumerRecords<byte[], byte[]> records) {
        for (TopicPartition partition : records.partitions()) {
            consumer.seek(partition, records.records(partition).getFirst().offset());
        }
    }

    private void commit() {
        try {
            consumer.commitSync(COMMIT_WITHIN);
            commitFailed = false;
        } catch (WakeupException e) {
            throw e;
        } catch (KafkaException e) {
            // The events are done. At worst they are handled once more.
            commitFailed = true;
            LOG.warn("Could not commit offsets: {}", e.toString());
        }
    }

    /** Asks {@link #run()} to stop. Safe from any thread. */
    @Override
    public void close() {
        consumer.wakeup();
    }
}
