package com.chatflow.gateway;

import com.chatflow.common.ChatEvent;
import com.chatflow.common.KafkaClients;
import com.chatflow.common.Topics;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

/** Writes events to Kafka and reports, per event, whether Kafka has saved it. */
public final class EventPublisher implements AutoCloseable {

    /** The producer does not always apply its own timeout while Kafka is down, so this one is what clients rely on. */
    private static final long ANSWER_WITHIN_SECONDS = 12;

    private final KafkaProducer<String, String> producer;

    public EventPublisher(String bootstrapServers) {
        Map<String, Object> config = new HashMap<>();
        config.put("acks", "all");               // saved means on every in-sync replica
        config.put("enable.idempotence", true);  // the producer's own retries add no copies
        config.put("linger.ms", 5);
        config.put("compression.type", "lz4");
        config.put("request.timeout.ms", 5_000);
        config.put("delivery.timeout.ms", 10_000);
        // send() must never wait: it runs on a WebSocket thread shared by many clients. With a wait of even
        // 100 ms, a Kafka outage left thousands of messages queued behind it. If the buffer is full, or the
        // topic's details are missing, the client gets an error at once.
        config.put("max.block.ms", 0);
        // So those details must not be dropped just because nobody wrote for 5 minutes.
        config.put("metadata.max.idle.ms", Duration.ofDays(30).toMillis());
        producer = new KafkaProducer<>(KafkaClients.config(bootstrapServers, config), new StringSerializer(), new StringSerializer());
        warmUp();
    }

    private void warmUp() {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (true) {
            try {
                producer.partitionsFor(Topics.EVENTS); // fails at once until the details have arrived
                return;
            } catch (KafkaException e) {
                if (System.nanoTime() > deadline) {
                    producer.close(Duration.ZERO);
                    throw e;
                }
                LockSupport.parkNanos(Duration.ofMillis(50).toNanos());
            }
        }
    }

    /**
     * Completes when Kafka has saved the event, or exceptionally if that is not certain in time. After
     * a failure the event may still be saved, so a client that retries can create a second copy.
     */
    public CompletableFuture<Void> publish(ChatEvent event) {
        CompletableFuture<Void> saved = new CompletableFuture<>();
        try {
            producer.send(new ProducerRecord<>(Topics.EVENTS, Topics.partition(event.roomId()),
                            String.valueOf(event.roomId()), event.toJson()),
                    (metadata, error) -> {
                        if (error == null) saved.complete(null);
                        else saved.completeExceptionally(error);
                    });
        } catch (KafkaException e) {
            saved.completeExceptionally(e);
        }
        return saved.orTimeout(ANSWER_WITHIN_SECONDS, TimeUnit.SECONDS);
    }

    /** Waits up to 10 s for events already handed over. */
    @Override
    public void close() {
        producer.close(Duration.ofSeconds(10));
    }
}
