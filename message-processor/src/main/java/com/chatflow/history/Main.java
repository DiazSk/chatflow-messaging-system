package com.chatflow.history;

import com.chatflow.common.Topics;

import java.net.InetSocketAddress;

/**
 * Starts the history consumer. Run more copies to share the load. Environment variables:
 *   KAFKA_BOOTSTRAP     Kafka address (default localhost:9092)
 *   KAFKA_REPLICAS      copies of each topic, used when creating them (default 1)
 *   CASSANDRA_HOST      any Cassandra node (default localhost)
 *   CASSANDRA_DC        its datacenter (default datacenter1)
 *   CASSANDRA_REPLICAS  copies of each row, used when creating the keyspace (default 1)
 */
public class Main {

    public static void main(String[] args) throws Exception {
        String kafka = env("KAFKA_BOOTSTRAP", "localhost:9092");
        Topics.ensure(kafka, Short.parseShort(env("KAFKA_REPLICAS", "1")));

        try (MessageStore store = new MessageStore(new InetSocketAddress(env("CASSANDRA_HOST", "localhost"), 9042),
                env("CASSANDRA_DC", "datacenter1"), Integer.parseInt(env("CASSANDRA_REPLICAS", "1")))) {
            HistoryConsumer history = new HistoryConsumer(kafka, "history", store::save);
            Thread main = Thread.currentThread();
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                history.close();
                try {
                    main.join(15_000); // let the current batch finish
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }));
            System.out.println("History consumer started");
            history.run();
        }
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isEmpty() ? fallback : value;
    }
}
