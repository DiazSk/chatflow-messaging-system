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

    /** Creates the topics if missing. With 3 or more replicas, a write needs 2 of them to count as saved. */
    public static void ensure(String bootstrapServers, short replicas) throws InterruptedException {
        Map<String, String> config = Map.of(
                "min.insync.replicas", replicas >= 3 ? "2" : "1",
                "retention.ms", String.valueOf(7L * 24 * 60 * 60 * 1000));
        try (Admin admin = Admin.create(KafkaClients.config(bootstrapServers, Map.of()))) {
            for (NewTopic topic : List.of(new NewTopic(EVENTS, PARTITIONS, replicas), new NewTopic(DEAD_LETTERS, 1, replicas))) {
                try {
                    admin.createTopics(List.of(topic.configs(config))).all().get();
                } catch (ExecutionException e) {
                    if (!(e.getCause() instanceof TopicExistsException)) throw new IllegalStateException(e.getCause());
                }
            }
        }
    }
}
