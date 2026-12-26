package com.chatflow.processor;

import com.chatflow.common.ChatEvent;
import com.chatflow.common.Topics;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.MountableFile;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static com.chatflow.processor.Stack.CQL;
import static com.chatflow.processor.Stack.KAFKA;
import static com.chatflow.processor.Stack.PRODUCER;
import static com.chatflow.processor.Stack.STORE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Copying v1's messages, and the check that says whether it worked. Debezium itself is in migration-run.sh. */
class MigrationTest {

    /** Word for word what Debezium 3.8 wrote for a row, except for the ID. */
    private static final String FROM_DEBEZIUM = """
            {"before":null,"after":{"message_id":"%s","room_id":3,"user_id":7,"username":"zoë","message":"she said \\"hi\\" \\\\ \
            \\uD83D\\uDC4B\\uD83C\\uDFFD","message_type":"TEXT","timestamp":1772937000123,"server_id":null,"client_ip":null,\
            "created_at":1773014399999},"source":{"version":"3.8.0.Final","connector":"mysql","name":"v1","ts_ms":1798312890000,\
            "snapshot":"true","db":"chatflow","sequence":null,"ts_us":1798312890000000,"ts_ns":1798312890000000000,"table":"messages",\
            "server_id":0,"gtid":null,"file":"binlog.000002","pos":1838049,"row":0,"thread":null,"query":null},"transaction":null,\
            "op":"r","ts_ms":1798312890404,"ts_us":1798312890404317,"ts_ns":1798312890404317498}""";
    /** The same row as v1 holds it. */
    private static final String IN_MYSQL = "INSERT INTO messages (message_id, room_id, user_id, username, message, message_type, "
            + "timestamp, created_at) VALUES ('%s', 3, 7, 'zoë', 'she said \"hi\" \\\\ 👋🏽', 'TEXT', "
            + "'2026-03-08 02:30:00.123', '2026-03-08 23:59:59.999')";

    @SuppressWarnings("resource")
    private static final GenericContainer<?> MYSQL = new GenericContainer<>("mysql:8.4")
            .withEnv("MYSQL_DATABASE", "chatflow").withEnv("MYSQL_ROOT_PASSWORD", "test")
            .withCommand("--innodb-buffer-pool-size=64M", "--performance-schema=OFF", "--skip-log-bin")
            .withCopyFileToContainer(MountableFile.forHostPath("../database/01-init-schema.sql"), "/docker-entrypoint-initdb.d/schema.sql")
            .withCreateContainerCmdModifier(c -> c.getHostConfig().withMemory(512L << 20))
            .withExposedPorts(3306)
            .waitingFor(Wait.forLogMessage(".*ready for connections.*port: 3306.*", 1));

    private static Connection v1;

    @BeforeAll
    static void startMySql() throws Exception {
        MYSQL.start();
        v1 = DriverManager.getConnection("jdbc:mysql://" + MYSQL.getHost() + ":" + MYSQL.getMappedPort(3306)
                + "/chatflow?allowPublicKeyRetrieval=true", "root", "test");
    }

    @AfterAll
    static void stopMySql() throws Exception {
        v1.close();
        MYSQL.stop();
    }

    @BeforeEach
    void empty() throws Exception {
        sql("TRUNCATE messages");
        for (String table : List.of("messages_by_room", "messages_by_user")) CQL.execute("TRUNCATE chat." + table);
    }

    @Test
    void copiesRowsFromKafkaAndSetsDeletionsAside() throws Exception {
        UUID id = UUID.randomUUID();
        sql(IN_MYSQL.formatted(id));
        String deletion = "{\"before\":{\"message_id\":\"" + id + "\"},\"after\":null,\"op\":\"d\"}";
        Topics.ensureLegacy(KAFKA.getBootstrapServers(), (short) 1);
        for (String value : List.of(FROM_DEBEZIUM.formatted(id), deletion, FROM_DEBEZIUM.formatted(id))) {
            PRODUCER.send(new ProducerRecord<>(Topics.LEGACY, id.toString(), value)).get();
        }
        List<String> setAside = new CopyOnWriteArrayList<>();
        try (var migrate = new Stack.Running("migrate-test", new EventConsumer(KAFKA.getBootstrapServers(), "migrate-test",
                Topics.LEGACY, Legacy::read, STORE::save,
                record -> setAside.add(new String(record.value(), StandardCharsets.UTF_8))))) {
            Stack.waitFor("all three records", Duration.ofSeconds(30), () -> migrate.committed() == 3);
        }
        assertEquals(List.of(deletion), setAside);
        assertEquals(List.of(), differences());
        ChatEvent copy = STORE.byRoom(3, null, 10).getFirst();
        assertEquals("she said \"hi\" \\ 👋🏽", copy.message());
        assertEquals(Instant.parse("2026-03-08T02:30:00.123Z").toEpochMilli(), copy.sentAt());
        assertEquals(Instant.parse("2026-03-08T23:59:59.999Z").toEpochMilli(), copy.createdAt());
    }

    @Test
    void theCheckIgnoresMessagesSentToV2() throws Exception {
        migrated(UUID.randomUUID());
        ChatEvent old = STORE.byRoom(3, null, 1).getFirst();
        // The second one pretends to be from v1, with the ID of a message that is.
        for (String clientId : new String[] {null, old.clientMessageId()}) {
            STORE.save(List.of(new ChatEvent(UUID.randomUUID(), clientId, 3, 7, "bob", "new", "TEXT", 1, old.createdAt() - 1)));
        }
        assertEquals(List.of(), differences());
    }

    @Test
    void theCheckNoticesAnythingChangedMissingOrExtra() throws Exception {
        UUID id = UUID.randomUUID();
        migrated(id);
        migrated(UUID.randomUUID());
        String row = " WHERE %s AND created_at='2026-03-08 23:59:59.999+0000' AND message_id=" + id;
        String byRoom = row.formatted("room_id=3 AND day='2026-03-08'");
        String byUser = row.formatted("user_id=7 AND month='2026-03-01'");

        CQL.execute("UPDATE chat.messages_by_room SET message='changed'" + byRoom);
        assertDiffers("room 3 on 2026-03-08");
        STORE.save(List.of(Legacy.read(FROM_DEBEZIUM.formatted(id))));
        assertEquals(List.of(), differences(), "copying the row again repairs it");

        CQL.execute("DELETE FROM chat.messages_by_user" + byUser);
        assertDiffers("user 7 in 2026-03");
        STORE.save(List.of(Legacy.read(FROM_DEBEZIUM.formatted(id))));

        CQL.execute("DELETE FROM chat.room_days WHERE room_id=3 AND day='2026-03-08'");
        assertDiffers("room 3 on 2026-03-08");
        STORE.save(List.of(Legacy.read(FROM_DEBEZIUM.formatted(id))));

        sql("DELETE FROM messages WHERE message_id='" + id + "'");
        assertDiffers("room 3 on 2026-03-08", "user 7 in 2026-03");
        assertFalse(new MigrationCheck(v1, STORE).run(Duration.ZERO));
    }

    @Test
    void theCheckFailsWhenThereIsNothingToCompare() throws Exception {
        assertFalse(new MigrationCheck(v1, STORE).run(Duration.ZERO));
        migrated(UUID.randomUUID());
        assertTrue(new MigrationCheck(v1, STORE).run(Duration.ZERO));
    }

    @Test
    void refusesRowsThatAreNotMessages() {
        String good = FROM_DEBEZIUM.formatted(UUID.randomUUID());
        for (String bad : List.of(FROM_DEBEZIUM.formatted("not-an-id"), good.replace("\"room_id\":3", "\"room_id\":0"),
                good.replace("\"username\":\"zoë\",", ""), "{}", "null")) {
            assertThrows(RuntimeException.class, () -> Legacy.read(bad), bad);
        }
    }

    /** A row in MySQL, and its copy. */
    private static void migrated(UUID id) throws SQLException {
        sql(IN_MYSQL.formatted(id));
        STORE.save(List.of(Legacy.read(FROM_DEBEZIUM.formatted(id))));
    }

    private static List<String> differences() throws SQLException {
        return new MigrationCheck(v1, STORE).differences(Instant.parse("2026-12-01T00:00:00Z"));
    }

    private static void assertDiffers(String... groups) throws SQLException {
        assertEquals(List.of(groups), differences().stream().map(line -> line.substring(0, line.indexOf(':'))).toList());
    }

    private static void sql(String statement) throws SQLException {
        try (var s = v1.createStatement()) {
            s.execute(statement);
        }
    }
}
