package com.chatflow.history;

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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/** Chat history in Cassandra. */
public final class MessageStore implements AutoCloseable {

    private final CqlSession session;
    private final PreparedStatement byRoom;
    private final PreparedStatement byUser;

    /** Waits for Cassandra if it is not up yet, then creates any missing tables. */
    public MessageStore(InetSocketAddress contactPoint, String datacenter, int replicas) {
        DriverConfigLoader config = DriverConfigLoader.programmaticBuilder()
                .withBoolean(DefaultDriverOption.RECONNECT_ON_INIT, true)
                .withDuration(DefaultDriverOption.RECONNECTION_BASE_DELAY, Duration.ofSeconds(1))
                .withDuration(DefaultDriverOption.RECONNECTION_MAX_DELAY, Duration.ofSeconds(10))
                .withString(DefaultDriverOption.REQUEST_CONSISTENCY, "LOCAL_QUORUM")
                .withDuration(DefaultDriverOption.REQUEST_TIMEOUT, Duration.ofSeconds(10))
                .withBoolean(DefaultDriverOption.REQUEST_DEFAULT_IDEMPOTENCE, true) // lets the driver retry
                .build();
        session = CqlSession.builder().addContactPoint(contactPoint).withLocalDatacenter(datacenter)
                .withConfigLoader(config).build();
        for (String statement : schema(replicas).split(";\\R")) {
            if (!statement.isBlank()) session.execute(statement);
        }
        byRoom = session.prepare("INSERT INTO chat.messages_by_room (room_id, day, created_at, message_id, "
                + "client_message_id, user_id, username, message, message_type, sent_at) VALUES (?,?,?,?,?,?,?,?,?,?)");
        byUser = session.prepare("INSERT INTO chat.messages_by_user (user_id, month, created_at, message_id, "
                + "client_message_id, room_id, message, message_type, sent_at) VALUES (?,?,?,?,?,?,?,?,?)");
    }

    /**
     * Returns once every event is in both tables. If it throws, some may be stored and some not:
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
            rooms.computeIfAbsent(e.roomId() + "/" + day, k -> BatchStatement.builder(DefaultBatchType.UNLOGGED))
                    .addStatement(withoutNulls(byRoom.bind(e.roomId(), day, createdAt, e.messageId(), e.clientMessageId(),
                            e.userId(), e.username(), e.message(), e.messageType(), sentAt)));
            writes.add(session.executeAsync(withoutNulls(byUser.bind(e.userId(), day.withDayOfMonth(1), createdAt,
                    e.messageId(), e.clientMessageId(), e.roomId(), e.message(), e.messageType(), sentAt)))
                    .toCompletableFuture());
        }
        rooms.values().forEach(batch -> writes.add(session.executeAsync(batch.build()).toCompletableFuture()));
        CompletableFuture.allOf(writes.toArray(CompletableFuture[]::new)).join();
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
