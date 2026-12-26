package com.chatflow.processor;

import com.chatflow.common.ChatEvent;
import com.chatflow.common.Topics;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static com.chatflow.processor.Stack.CASSANDRA;
import static com.chatflow.processor.Stack.CQL;
import static com.chatflow.processor.Stack.KAFKA;
import static com.chatflow.processor.Stack.PRODUCER;
import static com.chatflow.processor.Stack.STORE;
import static com.chatflow.processor.Stack.publish;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Storing messages: replays, failed writes, outages, unreadable records and long backlogs. */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class HistoryTest {

    @Test
    @Order(1)
    void replayingEverythingChangesNothing() throws Exception {
        List<ChatEvent> events = publish(1, 200);
        for (String group : List.of("first", "replay")) {
            try (var running = Stack.history(group, STORE::save)) {
                running.waitUntilCaughtUp();
            }
            assertStored(events);
        }
        for (ChatEvent e : events.subList(0, 2)) {
            var row = CQL.execute("SELECT message, client_message_id FROM chat.messages_by_room WHERE room_id=1 "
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
                STORE.save(batch.subList(0, batch.size() / 2));
                throw new IllegalStateException("half stored");
            }
            STORE.save(batch);
        };
        try (var running = Stack.history("flaky", flaky)) {
            running.waitUntilCaughtUp();
        }
        assertStored(events);
    }

    @Test
    @Order(3)
    void aCassandraOutageLosesNothing() throws Exception {
        try (var running = Stack.history("outage", STORE::save)) {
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
        for (String bad : unreadable) PRODUCER.send(new ProducerRecord<>(Topics.EVENTS, "4", bad)).get();
        events.addAll(publish(4, 50));
        AtomicInteger calls = new AtomicInteger();
        try (var running = Stack.history("unreadable", batch -> {
            if (calls.incrementAndGet() == 1) throw new IllegalStateException("retries must not add copies");
            STORE.save(batch);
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
        try (var running = Stack.history("backlog", STORE::save)) {
            running.waitUntilCaughtUp();
        }
        assertStored(events);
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
        CQL.execute(query).forEach(row -> ids.add(row.getUuid(0)));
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
}
