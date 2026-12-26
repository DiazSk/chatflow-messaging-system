package com.chatflow.processor;

import com.chatflow.common.KafkaClients;
import com.chatflow.common.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ExecutionException;

/** Keeps records that are not events, with their original bytes and where they came from. */
final class DeadLetters implements AutoCloseable {

    private final KafkaProducer<byte[], byte[]> producer;

    DeadLetters(String bootstrapServers) {
        producer = new KafkaProducer<>(KafkaClients.config(bootstrapServers, Map.of(
                "acks", "all",
                "delivery.timeout.ms", 10_000,
                "request.timeout.ms", 5_000)), new ByteArraySerializer(), new ByteArraySerializer());
    }

    /** Returns once Kafka has saved the copy, so an unreadable record is not lost either. */
    void add(ConsumerRecord<byte[], byte[]> record) {
        ProducerRecord<byte[], byte[]> copy = new ProducerRecord<>(Topics.DEAD_LETTERS, record.key(), record.value());
        copy.headers().add("source", (record.topic() + "-" + record.partition() + "@" + record.offset())
                .getBytes(StandardCharsets.UTF_8));
        try {
            producer.send(copy).get();
        } catch (ExecutionException e) {
            throw new IllegalStateException("dead-letter topic unavailable", e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    @Override
    public void close() {
        producer.close();
    }
}
