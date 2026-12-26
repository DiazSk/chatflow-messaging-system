package com.chatflow.processor;

import com.chatflow.common.ChatEvent;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Does Cassandra hold exactly the messages in v1's MySQL? Compares the number of messages and a checksum
 * of their contents, per room and day and per user and month. It reads MySQL directly, not what Debezium
 * made of it, so it also catches a row that was copied wrongly.
 */
final class MigrationCheck {

    private static final Duration RETRY_AFTER = Duration.ofSeconds(3);
    private static final int SHOWN = 20;

    /** A sum, so the order in which rows are read does not matter. */
    private record Total(long messages, long checksum) {
        static final Total NONE = new Total(0, 0);

        Total plus(Total other) {
            return new Total(messages + other.messages, checksum + other.checksum);
        }

        @Override
        public String toString() {
            return "%d messages, checksum %016x".formatted(messages, checksum);
        }
    }

    private final Connection v1;
    private final MessageStore store;

    MigrationCheck(Connection v1, MessageStore store) {
        this.v1 = v1;
        this.store = store;
    }

    /**
     * Compares everything stored before now, so v1 may still be taking messages. Copying takes a moment,
     * so a mismatch counts only if it is still there after the given time.
     */
    boolean run(Duration patience) throws SQLException, InterruptedException {
        Instant before = Instant.now();
        Instant giveUp = before.plus(patience);
        while (true) {
            Map<String, Total> expected = inMySql(before);
            List<String> differences = differences(expected, before);
            // Every message is counted once by room and once by user.
            long messages = expected.values().stream().mapToLong(Total::messages).sum() / 2;
            if (messages == 0) {
                System.out.println("FAILED: v1 has no messages, so nothing was checked");
                return false;
            }
            if (differences.isEmpty()) {
                System.out.printf("OK: all %d messages v1 stored before %s are in Cassandra, unchanged%n", messages, before);
                return true;
            }
            if (Instant.now().isAfter(giveUp)) {
                differences.stream().limit(SHOWN).forEach(System.out::println);
                System.out.printf("FAILED: %d groups differ, of the %d messages v1 stored before %s%n", differences.size(), messages, before);
                return false;
            }
            Thread.sleep(RETRY_AFTER);
        }
    }

    List<String> differences(Instant before) throws SQLException {
        return differences(inMySql(before), before);
    }

    private List<String> differences(Map<String, Total> expected, Instant before) {
        Map<String, Total> actual = inCassandra(before);
        List<String> differences = new ArrayList<>();
        Set<String> groups = new TreeSet<>(expected.keySet());
        groups.addAll(actual.keySet());
        for (String group : groups) {
            Total v1 = expected.getOrDefault(group, Total.NONE);
            Total v2 = actual.getOrDefault(group, Total.NONE);
            if (!v1.equals(v2)) differences.add(group + ": MySQL has " + v1 + "; Cassandra has " + v2);
        }
        return differences;
    }

    private Map<String, Total> inMySql(Instant before) throws SQLException {
        Map<String, Total> totals = new TreeMap<>();
        // Worked out by MySQL, because the driver would shift these times by the time zone of this machine.
        String millis = "TIMESTAMPDIFF(MICROSECOND, '1970-01-01', %s) DIV 1000";
        try (Statement query = v1.createStatement()) {
            query.setFetchSize(Integer.MIN_VALUE); // one row at a time, instead of the whole table in memory
            ResultSet row = query.executeQuery("SELECT message_id, room_id, user_id, username, message, message_type, "
                    + millis.formatted("timestamp") + ", " + millis.formatted("created_at") + " AS created FROM messages HAVING created < "
                    + before.toEpochMilli());
            while (row.next()) {
                add(totals, row.getString(1).toLowerCase(), row.getInt(2), row.getInt(3), row.getString(4), row.getString(5),
                        row.getString(6), row.getLong(7), row.getLong(8));
            }
        }
        return totals;
    }

    private Map<String, Total> inCassandra(Instant before) {
        Map<String, Total> byRoom = new TreeMap<>();
        Map<String, Total> byUser = new TreeMap<>();
        Map<Integer, Set<LocalDate>> listed = store.roomDays();
        store.scan("messages_by_room", e -> {
            // A day the room is not listed for is a day nobody can read.
            if (listed.getOrDefault(e.roomId(), Set.of()).contains(day(e.createdAt()))) add(byRoom, e, before);
        });
        store.scan("messages_by_user", e -> add(byUser, e, before));
        // Each table is judged on its own: by room from one, by user from the other.
        byRoom.keySet().removeIf(group -> group.startsWith("user"));
        byUser.keySet().removeIf(group -> group.startsWith("room"));
        byRoom.putAll(byUser);
        return byRoom;
    }

    private static void add(Map<String, Total> totals, ChatEvent e, Instant before) {
        if (e.createdAt() >= before.toEpochMilli()) return;
        if (!Objects.equals(e.clientMessageId(), Legacy.clientMessageId(e.messageId()))) return; // sent to v2 itself
        add(totals, e.messageId().toString(), e.roomId(), e.userId(), e.username(), e.message(), e.messageType(), e.sentAt(), e.createdAt());
    }

    private static void add(Map<String, Total> totals, String id, int room, int user, String username, String message,
                            String type, long sentAt, long createdAt) {
        String contents = String.join("\0", id, "" + room, "" + user, username, message, type, "" + sentAt, "" + createdAt);
        Total one = new Total(1, ByteBuffer.wrap(sha256(contents)).getLong());
        LocalDate day = day(createdAt);
        totals.merge("room " + room + " on " + day, one, Total::plus);
        totals.merge("user " + user + " in " + day.toString().substring(0, 7), one, Total::plus);
    }

    private static LocalDate day(long createdAt) {
        return LocalDate.ofInstant(Instant.ofEpochMilli(createdAt), ZoneOffset.UTC);
    }

    private static byte[] sha256(String text) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
