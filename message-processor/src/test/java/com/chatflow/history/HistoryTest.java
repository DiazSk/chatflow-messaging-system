package com.chatflow.history;

import com.chatflow.common.ChatEvent;
import com.chatflow.common.Topics;
import com.datastax.oss.driver.api.core.CqlSession;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.testcontainers.cassandra.CassandraContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/** Real Kafka and Cassandra. Each test uses its own room and consumer group. */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class HistoryTest {

    private static final long CREATED_AT = 1_767_323_045_678L; // 2026-01-02
    private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka-native:4.3.2")
            .withCreateContainerCmdModifier(c -> c.getHostConfig().withMemory(512L << 20));
    private static final CassandraContainer CASSANDRA = new CassandraContainer("cassandra:5.0")
            .withEnv("MAX_HEAP_SIZE", "512M").withEnv("HEAP_NEWSIZE", "128M")
            .withEnv("JVM_OPTS", "-Dcassandra.skip_wait_for_gossip_to_settle=0 -Dcassandra.ring_delay_ms=1")
            .withCreateContainerCmdModifier(c -> c.getHostConfig().withMemory(1L << 30));

    private static MessageStore store;
    private static CqlSession cql;
    private static KafkaProducer<String, String> producer;
    private static Admin admin;

    @BeforeAll
    static void start() throws Exception {
        Startables.deepStart(KAFKA, CASSANDRA).join();
        Topics.ensure(KAFKA.getBootstrapServers(), (short) 1);
        store = new MessageStore(CASSANDRA.getContactPoint(), CASSANDRA.getLocalDatacenter(), 1);
        cql = CqlSession.builder().addContactPoint(CASSANDRA.getContactPoint())
                .withLocalDatacenter(CASSANDRA.getLocalDatacenter()).build();
        Map<String, Object> kafka = Map.of("bootstrap.servers", KAFKA.getBootstrapServers());
        producer = new KafkaProducer<>(kafka, new StringSerializer(), new StringSerializer());
        admin = Admin.create(kafka);
    }

    @AfterAll
    static void stop() {
        producer.close();
        admin.close();
        cql.close();
        store.close();
        KAFKA.stop();
        CASSANDRA.stop();
    }

    @Test
    @Order(1)
    void replayingEverythingChangesNothing() throws Exception {
        List<ChatEvent> events = publish(1, 200);
        for (String group : List.of("first", "replay")) {
            try (var running = new Running(group, store::save)) {
                running.waitUntilCaughtUp();
            }
            assertStored(events);
        }
        for (ChatEvent e : events.subList(0, 2)) {
            var row = cql.execute("SELECT message, client_message_id FROM chat.messages_by_room WHERE room_id=1 "
                    + "AND day='2026-01-02' AND created_at=? AND message_id=?", Instant.ofEpochMilli(e.createdAt()), e.messageId()).one();
            assertEquals(e.message(), row.getString("message"));
            assertEquals(e.clientMessageId(), row.getString("client_message_id"));
        }
    }

    @Test
    @Order(2)
    void aFailedWriteIsRetriedNotSkipped() throws Exception {
        List<ChatEvent> events = publish(2, 1_200);
        AtomicInteger calls = new AtomicInteger();
        Consumer<List<ChatEvent>> flaky = batch -> {
            int call = calls.incrementAndGet();
            if (call == 1) throw new IllegalStateException("nothing stored");
            if (call == 2) {
                store.save(batch.subList(0, batch.size() / 2));
                throw new IllegalStateException("half stored");
            }
            store.save(batch);
        };
        try (var running = new Running("flaky", flaky)) {
            running.waitUntilCaughtUp();
        }
        assertStored(events);
    }

    @Test
    @Order(3)
    void aCassandraOutageLosesNothing() throws Exception {
        try (var running = new Running("outage", store::save)) {
            running.waitUntilCaughtUp();
            long before = running.committed();
            CASSANDRA.getDockerClient().pauseContainerCmd(CASSANDRA.getContainerId()).exec();
            List<ChatEvent> events;
            try {
                events = publish(3, 1_000);
                Thread.sleep(13_000); // past the 10 s write timeout, so at least one attempt has failed
                assertEquals(before, running.committed(), "marked done while Cassandra was down");
            } finally {
                CASSANDRA.getDockerClient().unpauseContainerCmd(CASSANDRA.getContainerId()).exec();
            }
            running.waitUntilCaughtUp();
            assertStored(events);
        }
    }

    @Test
    @Order(4)
    void unreadableRecordsAreSetAsideAndTheRestStored() throws Exception {
        List<String> unreadable = List.of("not json", "{}", "null", "{\"messageId\":\"x\"}");
        List<ChatEvent> events = new ArrayList<>(publish(4, 50));
        for (String bad : unreadable) producer.send(new ProducerRecord<>(Topics.EVENTS, "4", bad)).get();
        events.addAll(publish(4, 50));
        AtomicInteger calls = new AtomicInteger();
        try (var running = new Running("unreadable", batch -> {
            if (calls.incrementAndGet() == 1) throw new IllegalStateException("retries must not add copies");
            store.save(batch);
        })) {
            running.waitUntilCaughtUp();
        }
        assertStored(events);
        assertEquals(unreadable, deadLetters());
    }

    @Test
    @Order(5)
    void aLongBacklogInOneRoomDrainsFully() throws Exception {
        List<ChatEvent> events = publish(5, 120_000);
        try (var running = new Running("backlog", store::save)) {
            running.waitUntilCaughtUp();
        }
        assertStored(events);
    }

    private static List<ChatEvent> publish(int room, int count) throws Exception {
        List<ChatEvent> events = IntStream.range(0, count).mapToObj(i -> new ChatEvent(UUID.randomUUID(), i % 2 == 0 ? "client-" + i : null, room,
                room * 1_000 + i % 10, "alice", "said \"hi\" \\ 👋🏽 #" + i, "TEXT", CREATED_AT, CREATED_AT + i / 3)).toList();
        for (ChatEvent e : events) producer.send(new ProducerRecord<>(Topics.EVENTS, String.valueOf(room), e.toJson()));
        producer.flush();
        return events;
    }

    /** Both tables hold exactly these events for their room. */
    private static void assertStored(List<ChatEvent> events) {
        Set<UUID> expected = events.stream().map(ChatEvent::messageId).collect(Collectors.toSet());
        int room = events.getFirst().roomId();
        assertSameIds(expected, ids("SELECT message_id FROM chat.messages_by_room WHERE room_id=" + room + " AND day='2026-01-02'"));
        List<UUID> byUser = new ArrayList<>();
        for (int user = room * 1_000; user < room * 1_000 + 10; user++) {
            byUser.addAll(ids("SELECT message_id FROM chat.messages_by_user WHERE user_id=" + user + " AND month='2026-01-01'"));
        }
        assertSameIds(expected, byUser);
    }

    private static List<UUID> ids(String query) {
        List<UUID> ids = new ArrayList<>();
        cql.execute(query).forEach(row -> ids.add(row.getUuid(0)));
        return ids;
    }

    private static void assertSameIds(Set<UUID> expected, List<UUID> stored) {
        assertEquals(expected.size(), stored.size(), "rows stored");
        assertTrue(new HashSet<>(stored).equals(expected), "different messages stored");
    }

    private static List<String> deadLetters() {
        try (var consumer = new KafkaConsumer<>(Map.<String, Object>of("bootstrap.servers", KAFKA.getBootstrapServers()),
                new StringDeserializer(), new StringDeserializer())) {
            List<TopicPartition> partition = List.of(new TopicPartition(Topics.DEAD_LETTERS, 0));
            consumer.assign(partition);
            consumer.seekToBeginning(partition);
            long end = consumer.endOffsets(partition).get(partition.getFirst());
            List<String> values = new ArrayList<>();
            while (consumer.position(partition.getFirst()) < end) {
                consumer.poll(Duration.ofMillis(200)).forEach(r -> values.add(r.value()));
            }
            return values;
        }
    }

    private static void waitFor(String what, Duration limit, Callable<Boolean> condition) throws Exception {
        long deadline = System.nanoTime() + limit.toNanos();
        while (!condition.call()) {
            if (System.nanoTime() > deadline) fail("timed out waiting for " + what);
            Thread.sleep(200);
        }
    }

    /** A consumer on its own thread. */
    private static final class Running implements AutoCloseable {
        private final String group;
        private final HistoryConsumer consumer;
        private final Thread thread;

        Running(String group, Consumer<List<ChatEvent>> store) {
            this.group = group;
            consumer = new HistoryConsumer(KAFKA.getBootstrapServers(), group, store);
            thread = Thread.ofPlatform().name("history-" + group).start(consumer);
        }

        long committed() throws Exception {
            return admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get().values().stream()
                    .filter(java.util.Objects::nonNull).mapToLong(o -> o.offset()).sum();
        }

        void waitUntilCaughtUp() throws Exception {
            var partitions = admin.describeTopics(List.of(Topics.EVENTS)).allTopicNames().get().get(Topics.EVENTS)
                    .partitions().stream().collect(Collectors.toMap(p -> new TopicPartition(Topics.EVENTS, p.partition()),
                            p -> OffsetSpec.latest()));
            long end = admin.listOffsets(partitions).all().get().values().stream().mapToLong(o -> o.offset()).sum();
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
