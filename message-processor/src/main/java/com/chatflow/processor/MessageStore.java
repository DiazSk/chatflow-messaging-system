package com.chatflow.processor;

import com.chatflow.common.ChatEvent;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverConfigLoader;
import com.datastax.oss.driver.api.core.cql.AsyncResultSet;
import com.datastax.oss.driver.api.core.cql.BatchStatement;
import com.datastax.oss.driver.api.core.cql.BatchStatementBuilder;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.DefaultBatchType;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.datastax.oss.driver.api.core.metadata.Node;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

/** Chat history in Cassandra. */
public final class MessageStore implements AutoCloseable {

    /** How far back a user's messages are looked for. Each month is one query. */
    private static final int USER_MONTHS = 24;

    private static final List<String> TABLES = List.of("messages_by_room", "messages_by_user", "room_days");

    private static final String COLUMNS = "message_id, client_message_id, room_id, user_id, username, message, message_type, sent_at, created_at";

    /** A position in a list of messages. The ID settles the order of messages from the same millisecond. */
    public record Cursor(long createdAt, UUID messageId) { }

    private final CqlSession session;
    private final PreparedStatement byRoom;
    private final PreparedStatement byUser;
    private final PreparedStatement roomDay;
    private final PreparedStatement readRoomDays;
    private final PreparedStatement readRoom;
    private final PreparedStatement readRoomBefore;
    private final PreparedStatement readRoomAfter;
    private final PreparedStatement readUser;
    private final PreparedStatement readUserBefore;

    /** Waits until one of these Cassandra nodes is up, then creates any missing tables. */
    public MessageStore(List<InetSocketAddress> contactPoints, String datacenter, int replicas) {
        DriverConfigLoader config = DriverConfigLoader.programmaticBuilder()
                .withBoolean(DefaultDriverOption.RECONNECT_ON_INIT, true)
                .withDuration(DefaultDriverOption.RECONNECTION_BASE_DELAY, Duration.ofSeconds(1))
                .withDuration(DefaultDriverOption.RECONNECTION_MAX_DELAY, Duration.ofSeconds(10))
                .withString(DefaultDriverOption.REQUEST_CONSISTENCY, "LOCAL_QUORUM")
                .withDuration(DefaultDriverOption.REQUEST_TIMEOUT, Duration.ofSeconds(10))
                .withBoolean(DefaultDriverOption.REQUEST_DEFAULT_IDEMPOTENCE, true) // lets the driver retry
                .build();
        session = CqlSession.builder().addContactPoints(contactPoints).withLocalDatacenter(datacenter)
                .withConfigLoader(config).build();
        createTables(replicas);
        // Another service may have created them a moment ago. Waits (up to 10 s) until every node has them.
        session.checkSchemaAgreement();
        byRoom = session.prepare("INSERT INTO chat.messages_by_room (room_id, day, created_at, message_id, "
                + "client_message_id, user_id, username, message, message_type, sent_at) VALUES (?,?,?,?,?,?,?,?,?,?)");
        byUser = session.prepare("INSERT INTO chat.messages_by_user (user_id, month, created_at, message_id, "
                + "client_message_id, room_id, username, message, message_type, sent_at) VALUES (?,?,?,?,?,?,?,?,?,?)");
        roomDay = session.prepare("INSERT INTO chat.room_days (room_id, day) VALUES (?,?)");

        readRoomDays = session.prepare("SELECT day FROM chat.room_days WHERE room_id=?");
        String room = "SELECT " + COLUMNS + " FROM chat.messages_by_room WHERE room_id=? AND day=?";
        readRoom = session.prepare(room + " LIMIT ?");
        readRoomBefore = session.prepare(room + " AND (created_at, message_id) < (?,?) LIMIT ?");
        readRoomAfter = session.prepare(room + " AND (created_at, message_id) > (?,?) ORDER BY created_at ASC, message_id ASC LIMIT ?");
        String user = "SELECT " + COLUMNS + " FROM chat.messages_by_user WHERE user_id=? AND month=?";
        readUser = session.prepare(user + " LIMIT ?");
        readUserBefore = session.prepare(user + " AND (created_at, message_id) < (?,?) LIMIT ?");
    }

    private void createTables(int replicas) {
        // Not on every start: creating them needs one particular node, which may be the one that is down.
        boolean exist = session.getMetadata().getKeyspace("chat")
                .map(chat -> TABLES.stream().allMatch(table -> chat.getTable(table).isPresent())).orElse(false);
        if (exist) return;
        // Services that start together must all ask the same node. Two nodes could each create the table,
        // under different internal IDs, and then disagree about it.
        Node node = session.getMetadata().getNodes().values().stream().min(Comparator.comparing(Node::getHostId)).orElseThrow();
        for (String statement : schema(replicas).split(";\\R")) {
            if (!statement.isBlank()) session.execute(SimpleStatement.newInstance(statement).setNode(node));
        }
    }

    /**
     * Returns once every event is in every table. If it throws, some may be stored and some not:
     * save the same events again.
     */
    public void save(List<ChatEvent> events) {
        // A room's events for one day share a partition, so Cassandra can take them as a single write.
        Map<String, BatchStatementBuilder> rooms = new HashMap<>();
        List<CompletableFuture<AsyncResultSet>> writes = new ArrayList<>();
        for (ChatEvent e : events) {
            Instant createdAt = Instant.ofEpochMilli(e.createdAt());
            Instant sentAt = Instant.ofEpochMilli(e.sentAt());
            LocalDate day = LocalDate.ofInstant(createdAt, ZoneOffset.UTC);
            rooms.computeIfAbsent(e.roomId() + "/" + day, k -> {
                        writes.add(session.executeAsync(roomDay.bind(e.roomId(), day)).toCompletableFuture());
                        return BatchStatement.builder(DefaultBatchType.UNLOGGED);
                    })
                    .addStatement(withoutNulls(byRoom.bind(e.roomId(), day, createdAt, e.messageId(), e.clientMessageId(),
                            e.userId(), e.username(), e.message(), e.messageType(), sentAt)));
            writes.add(session.executeAsync(withoutNulls(byUser.bind(e.userId(), day.withDayOfMonth(1), createdAt,
                    e.messageId(), e.clientMessageId(), e.roomId(), e.username(), e.message(), e.messageType(), sentAt)))
                    .toCompletableFuture());
        }
        rooms.values().forEach(batch -> writes.add(session.executeAsync(batch.build()).toCompletableFuture()));
        CompletableFuture.allOf(writes.toArray(CompletableFuture[]::new)).join();
    }

    /** A room's messages older than the cursor, or its latest if there is none. Newest first. */
    public List<ChatEvent> byRoom(int roomId, Cursor before, int limit) {
        List<ChatEvent> found = new ArrayList<>();
        for (LocalDate day : days(roomId)) {
            if (found.size() == limit) break;
            if (before != null && day.isAfter(day(before))) continue;
            read(found, before == null ? readRoom.bind(roomId, day, limit - found.size())
                    : readRoomBefore.bind(roomId, day, Instant.ofEpochMilli(before.createdAt()), before.messageId(), limit - found.size()));
        }
        return found;
    }

    /** A room's messages newer than the cursor. Oldest first. */
    public List<ChatEvent> byRoomAfter(int roomId, Cursor after, int limit) {
        List<ChatEvent> found = new ArrayList<>();
        for (LocalDate day : days(roomId).reversed()) {
            if (found.size() == limit) break;
            if (day.isBefore(day(after))) continue;
            read(found, readRoomAfter.bind(roomId, day, Instant.ofEpochMilli(after.createdAt()), after.messageId(), limit - found.size()));
        }
        return found;
    }

    /** A user's messages older than the cursor, or their latest if there is none. Newest first. */
    public List<ChatEvent> byUser(int userId, Cursor before, int limit) {
        List<ChatEvent> found = new ArrayList<>();
        LocalDate thisMonth = LocalDate.now(ZoneOffset.UTC).withDayOfMonth(1);
        for (int back = 0; back < USER_MONTHS && found.size() < limit; back++) {
            LocalDate month = thisMonth.minusMonths(back);
            if (before != null && month.isAfter(day(before))) continue;
            read(found, before == null ? readUser.bind(userId, month, limit - found.size())
                    : readUserBefore.bind(userId, month, Instant.ofEpochMilli(before.createdAt()), before.messageId(), limit - found.size()));
        }
        return found;
    }

    /** Hands over every row of messages_by_room or messages_by_user. Reads the whole table: for checks, not for users. */
    void scan(String table, Consumer<ChatEvent> each) {
        session.execute("SELECT " + COLUMNS + " FROM chat." + table).forEach(row -> each.accept(event(row)));
    }

    /** Every day each room is listed as having messages on. */
    Map<Integer, Set<LocalDate>> roomDays() {
        Map<Integer, Set<LocalDate>> days = new HashMap<>();
        session.execute("SELECT room_id, day FROM chat.room_days")
                .forEach(row -> days.computeIfAbsent(row.getInt(0), room -> new HashSet<>()).add(row.getLocalDate(1)));
        return days;
    }

    /** Throws if Cassandra does not answer. */
    public void ping() {
        session.execute("SELECT now() FROM system.local");
    }

    /** The days a room has messages on, newest first. */
    private List<LocalDate> days(int roomId) {
        return session.execute(readRoomDays.bind(roomId)).all().stream().map(row -> row.getLocalDate(0)).toList();
    }

    private static LocalDate day(Cursor cursor) {
        return LocalDate.ofInstant(Instant.ofEpochMilli(cursor.createdAt()), ZoneOffset.UTC);
    }

    private void read(List<ChatEvent> into, BoundStatement query) {
        session.execute(query).forEach(row -> into.add(event(row)));
    }

    private static ChatEvent event(Row row) {
        return new ChatEvent(row.getUuid("message_id"), row.getString("client_message_id"), row.getInt("room_id"),
                row.getInt("user_id"), row.getString("username"), row.getString("message"), row.getString("message_type"),
                row.getInstant("sent_at").toEpochMilli(), row.getInstant("created_at").toEpochMilli());
    }

    /** Writing null stores a deletion marker, which slows every later read. Leaving the column out does not. */
    private static BoundStatement withoutNulls(BoundStatement row) {
        return row.isNull("client_message_id") ? row.unset("client_message_id") : row;
    }

    private static String schema(int replicas) {
        try (InputStream in = MessageStore.class.getResourceAsStream("/schema.cql")) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8)
                    .replaceAll("(?m)^--.*$", "")
                    .replace("${replicas}", String.valueOf(replicas));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public void close() {
        session.close();
    }
}
