package com.chatflow.common;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.errors.TopicExistsException;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

public final class Topics {

    /** Every accepted message, keyed by room so a room's messages stay in order. */
    public static final String EVENTS = "chat.events";
    /** Records no consumer could parse, with their original bytes. */
    public static final String DEAD_LETTERS = "chat.dlq";

    /** Changes to v1's messages table, during a migration. Debezium names it after the server, database and table. */
    public static final String LEGACY = "v1.chatflow.messages";

    private static final int PARTITIONS = 12;

    /** Rooms are numbered 1 to this. */
    public static final int ROOMS = 20;

    /** Redis channels that carry each room's live messages, and the pattern that matches them all. */
    public static final String LIVE_CHANNEL = "room:";
    public static final String LIVE_CHANNELS = LIVE_CHANNEL + "*";

    private Topics() { }

    /** Where a room's events are, so a reader can check how far that room has been stored. */
    public static int partition(int roomId) {
        return roomId % PARTITIONS;
    }

    /** Creates the topics if missing. */
    public static void ensure(String bootstrapServers, short replicas) throws InterruptedException {
        create(bootstrapServers, replicas, Map.of(EVENTS, PARTITIONS, DEAD_LETTERS, 1));
    }

    /** Creates the migration's topic if missing. Only a migration needs it. */
    public static void ensureLegacy(String bootstrapServers, short replicas) throws InterruptedException {
        create(bootstrapServers, replicas, Map.of(LEGACY, PARTITIONS));
    }

    /** With 3 or more replicas, a write needs 2 of them to count as saved. */
    private static void create(String bootstrapServers, short replicas, Map<String, Integer> partitions) throws InterruptedException {
        Map<String, String> config = Map.of(
                "min.insync.replicas", replicas >= 3 ? "2" : "1",
                "retention.ms", String.valueOf(7L * 24 * 60 * 60 * 1000));
        try (Admin admin = Admin.create(KafkaClients.config(bootstrapServers, Map.of()))) {
            for (Map.Entry<String, Integer> topic : partitions.entrySet()) {
                try {
                    admin.createTopics(List.of(new NewTopic(topic.getKey(), topic.getValue(), replicas).configs(config))).all().get();
                } catch (ExecutionException e) {
                    if (!(e.getCause() instanceof TopicExistsException)) throw new IllegalStateException(e.getCause());
                }
            }
        }
    }
}
