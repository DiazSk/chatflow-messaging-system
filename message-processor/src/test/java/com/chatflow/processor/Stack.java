package com.chatflow.processor;

import com.chatflow.common.ChatEvent;
import com.chatflow.common.Topics;
import com.datastax.oss.driver.api.core.CqlSession;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.testcontainers.cassandra.CassandraContainer;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.kafka.KafkaContainer;
import redis.clients.jedis.RedisClient;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * One Kafka, Cassandra and Redis for all test classes, because Cassandra is slow to start.
 * Testcontainers removes them when the tests end. Each test uses its own room and consumer group.
 */
final class Stack {

    static final long CREATED_AT = 1_767_323_045_678L; // 2026-01-02
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka-native:4.3.2")
            .withStartupAttempts(3) // this image has crashed while starting
            .withCreateContainerCmdModifier(c -> c.getHostConfig().withMemory(512L << 20));
    static final CassandraContainer CASSANDRA = new CassandraContainer("cassandra:5.0")
            .withEnv("MAX_HEAP_SIZE", "512M").withEnv("HEAP_NEWSIZE", "128M")
            .withEnv("JVM_OPTS", "-Dcassandra.skip_wait_for_gossip_to_settle=0 -Dcassandra.ring_delay_ms=1")
            .withCreateContainerCmdModifier(c -> c.getHostConfig().withMemory(1L << 30));
    static final GenericContainer<?> REDIS_SERVER = new GenericContainer<>("redis:7.4-alpine").withExposedPorts(6379);

    static final MessageStore STORE;
    static final CqlSession CQL;
    static final RedisClient REDIS;
    static final KafkaProducer<String, String> PRODUCER;
    static final Admin ADMIN;
    static final DeadLetters DEAD_LETTERS;

    static {
        // One by one: started from other threads, they would wait for this class to finish loading, forever.
        KAFKA.start();
        CASSANDRA.start();
        REDIS_SERVER.start();
        try {
            Topics.ensure(KAFKA.getBootstrapServers(), (short) 1);
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
        STORE = new MessageStore(List.of(CASSANDRA.getContactPoint()), CASSANDRA.getLocalDatacenter(), 1);
        CQL = CqlSession.builder().addContactPoint(CASSANDRA.getContactPoint())
                .withLocalDatacenter(CASSANDRA.getLocalDatacenter()).build();
        REDIS = RedisClient.create(REDIS_SERVER.getHost(), REDIS_SERVER.getMappedPort(6379));
        Map<String, Object> kafka = Map.of("bootstrap.servers", KAFKA.getBootstrapServers());
        PRODUCER = new KafkaProducer<>(kafka, new StringSerializer(), new StringSerializer());
        ADMIN = Admin.create(kafka);
        DEAD_LETTERS = new DeadLetters(KAFKA.getBootstrapServers());
    }

    private Stack() { }

    static List<ChatEvent> publish(int room, int count) throws Exception {
        List<ChatEvent> events = IntStream.range(0, count).mapToObj(i -> new ChatEvent(UUID.randomUUID(), i % 2 == 0 ? "client-" + i : null, room,
                room * 1_000 + i % 10, "alice", "said \"hi\" \\ 👋🏽 #" + i, "TEXT", CREATED_AT, CREATED_AT + i / 3)).toList();
        for (ChatEvent e : events) PRODUCER.send(new ProducerRecord<>(Topics.EVENTS, Topics.partition(room), String.valueOf(room), e.toJson()));
        PRODUCER.flush();
        return events;
    }

    static void waitFor(String what, Duration limit, Callable<Boolean> condition) throws Exception {
        long deadline = System.nanoTime() + limit.toNanos();
        while (!condition.call()) {
            if (System.nanoTime() > deadline) fail("timed out waiting for " + what);
            Thread.sleep(200);
        }
    }

    /** The history consumer with the given store, on its own thread. */
    static Running history(String group, Consumer<List<ChatEvent>> store) {
        return new Running(group, new EventConsumer(KAFKA.getBootstrapServers(), group, store, DEAD_LETTERS::add));
    }

    /** A consumer on its own thread. */
    static final class Running implements AutoCloseable {
        private final String group;
        private final AutoCloseable consumer;
        private final Thread thread;

        <C extends Runnable & AutoCloseable> Running(String group, C consumer) {
            this.group = group;
            this.consumer = consumer;
            thread = Thread.ofPlatform().name(group).start(consumer);
        }

        long committed() throws Exception {
            return ADMIN.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get().values().stream()
                    .filter(java.util.Objects::nonNull).mapToLong(o -> o.offset()).sum();
        }

        void waitUntilCaughtUp() throws Exception {
            var partitions = ADMIN.describeTopics(List.of(Topics.EVENTS)).allTopicNames().get().get(Topics.EVENTS)
                    .partitions().stream().collect(Collectors.toMap(p -> new TopicPartition(Topics.EVENTS, p.partition()),
                            p -> OffsetSpec.latest()));
            long end = ADMIN.listOffsets(partitions).all().get().values().stream().mapToLong(o -> o.offset()).sum();
            waitFor(group + " to reach offset " + end, Duration.ofSeconds(90), () -> committed() >= end);
        }

        @Override
        public void close() throws Exception {
            consumer.close();
            thread.join(20_000);
            assertTrue(!thread.isAlive(), "consumer did not stop");
        }
    }
}
