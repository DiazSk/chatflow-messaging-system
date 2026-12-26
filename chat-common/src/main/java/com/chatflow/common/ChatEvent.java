package com.chatflow.common;

import com.google.gson.Gson;

import java.util.Objects;
import java.util.UUID;

/**
 * One chat message as stored in Kafka. The gateway creates it once; replaying it always writes the
 * same database keys, because every key comes from the event and none from the clock.
 *
 * @param clientMessageId optional ID chosen by the client, the same on a retry
 * @param sentAt          client clock, epoch ms: shown to users, never used for ordering
 * @param createdAt       gateway clock, epoch ms: used for ordering and partitioning
 */
public record ChatEvent(UUID messageId, String clientMessageId, int roomId, int userId, String username,
                        String message, String messageType, long sentAt, long createdAt) {

    private static final Gson GSON = new Gson();

    public ChatEvent {
        Objects.requireNonNull(messageId, "messageId");
        Objects.requireNonNull(username, "username");
        Objects.requireNonNull(message, "message");
        Objects.requireNonNull(messageType, "messageType");
        if (roomId <= 0 || userId <= 0 || createdAt <= 0) {
            throw new IllegalArgumentException("roomId, userId and createdAt must be positive");
        }
    }

    public String toJson() {
        return GSON.toJson(this);
    }

    /** @throws RuntimeException if the text is not a complete event */
    public static ChatEvent fromJson(String json) {
        return Objects.requireNonNull(GSON.fromJson(json, ChatEvent.class), "empty event");
    }
}
