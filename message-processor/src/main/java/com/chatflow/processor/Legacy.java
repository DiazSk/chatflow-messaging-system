package com.chatflow.processor;

import com.chatflow.common.ChatEvent;
import com.google.gson.Gson;

import java.util.Objects;
import java.util.UUID;

/** Reads rows of v1's messages table, as Debezium writes them to Kafka. */
final class Legacy {

    private static final Gson GSON = new Gson();

    /** The state of a row after a change; empty if the row was deleted. */
    private record Change(Row after) { }

    /**
     * Names match v1's columns. Times are epoch ms as if v1's DATETIME values were UTC, which is right only if
     * v1 ran in UTC: the column does not say.
     */
    private record Row(String message_id, int room_id, int user_id, String username, String message, String message_type,
                       long timestamp, long created_at) { }

    private Legacy() { }

    /** @throws RuntimeException for a deletion, which v1 never does, or a row that is not a valid message */
    static ChatEvent read(String json) {
        Row row = Objects.requireNonNull(GSON.fromJson(json, Change.class).after, "row deleted");
        UUID id = UUID.fromString(row.message_id);
        return new ChatEvent(id, clientMessageId(id), row.room_id, row.user_id, row.username, row.message,
                row.message_type, row.timestamp, row.created_at);
    }

    /**
     * Marks a message as v1's, so a check can tell it from what v2 took in meanwhile. It cannot be
     * forged: clients choose this ID, but not the message ID in it.
     */
    static String clientMessageId(UUID messageId) {
        return "v1-" + messageId;
    }
}
