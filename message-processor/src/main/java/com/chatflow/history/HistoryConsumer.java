package com.chatflow.history;

import com.chatflow.common.ChatEvent;
import com.chatflow.common.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.function.Consumer;

/**
 * Copies events from Kafka to storage. Kafka is told a batch is done only after all of it is
 * stored, so a crash at any point means some events are stored again, never that some are missing.
 */
public final class HistoryConsumer implements Runnable, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(HistoryConsumer.class);
    private static final long FIRST_RETRY_MS = 500;
    private static final long MAX_RETRY_MS = 10_000; // with the 10 s write timeout, far below max.poll.interval.ms

    private final Consumer<List<ChatEvent>> store;
    private final KafkaConsumer<byte[], byte[]> consumer;
    private final KafkaProducer<byte[], byte[]> deadLetters;

    /** @param store returns only when all given events are stored; may be given the same event twice */
    public HistoryConsumer(String bootstrapServers, String groupId, Consumer<List<ChatEvent>> store) {
        this.store = store;
        consumer = new KafkaConsumer<>(Map.of(
                "bootstrap.servers", bootstrapServers,
                "group.id", groupId,
                "enable.auto.commit", false,
                "auto.offset.reset", "earliest",
                // How long a crashed consumer's partitions wait before another one gets them (default 45 s).
                "session.timeout.ms", 10_000,
                "max.poll.records", 500), new ByteArrayDeserializer(), new ByteArrayDeserializer());
        deadLetters = new KafkaProducer<>(Map.of(
                "bootstrap.servers", bootstrapServers,
                "acks", "all",
                "delivery.timeout.ms", 10_000,
                "request.timeout.ms", 5_000), new ByteArraySerializer(), new ByteArraySerializer());
    }

    /** Runs until {@link #close()}. */
    @Override
    public void run() {
        long retryMs = FIRST_RETRY_MS;
        try (consumer; deadLetters) {
            consumer.subscribe(List.of(Topics.EVENTS));
            while (true) {
                ConsumerRecords<byte[], byte[]> records = consumer.poll(Duration.ofSeconds(1));
                if (records.isEmpty()) continue;
                try {
                    process(records);
                    retryMs = FIRST_RETRY_MS;
                } catch (RuntimeException e) {
                    // Nothing is skipped: one batch that cannot be stored holds up the ones behind it.
                    LOG.warn("Could not store {} events, retrying in {} ms: {}", records.count(), retryMs, e.toString());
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
        Map<ConsumerRecord<byte[], byte[]>, RuntimeException> unreadable = new LinkedHashMap<>();
        for (ConsumerRecord<byte[], byte[]> record : records) {
            try {
                events.add(ChatEvent.fromJson(new String(record.value(), StandardCharsets.UTF_8)));
            } catch (RuntimeException e) {
                unreadable.put(record, e);
            }
        }
        store.accept(events);
        unreadable.forEach(this::setAside); // after storing, so retries during an outage add no copies
    }

    /** Waits until Kafka has saved the copy, so an unreadable record is not lost either. */
    private void setAside(ConsumerRecord<byte[], byte[]> record, RuntimeException reason) {
        LOG.warn("Unreadable record at {}-{} offset {}: {}", record.topic(), record.partition(), record.offset(), reason.toString());
        ProducerRecord<byte[], byte[]> copy = new ProducerRecord<>(Topics.DEAD_LETTERS, record.key(), record.value());
        copy.headers().add("source", (record.topic() + "-" + record.partition() + "@" + record.offset()).getBytes(StandardCharsets.UTF_8));
        copy.headers().add("reason", reason.toString().getBytes(StandardCharsets.UTF_8));
        try {
            deadLetters.send(copy).get();
        } catch (ExecutionException e) {
            throw new IllegalStateException("dead-letter topic unavailable", e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private void rewind(ConsumerRecords<byte[], byte[]> records) {
        for (TopicPartition partition : records.partitions()) {
            consumer.seek(partition, records.records(partition).getFirst().offset());
        }
    }

    private void commit() {
        try {
            consumer.commitSync();
        } catch (WakeupException e) {
            throw e;
        } catch (KafkaException e) {
            // The events are stored. At worst they are delivered and stored once more.
            LOG.warn("Could not commit offsets: {}", e.toString());
        }
    }

    /** Asks {@link #run()} to stop. Safe from any thread. */
    @Override
    public void close() {
        consumer.wakeup();
    }
}
