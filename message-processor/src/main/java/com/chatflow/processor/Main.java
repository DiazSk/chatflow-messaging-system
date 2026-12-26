package com.chatflow.processor;

import com.chatflow.common.Topics;
import redis.clients.jedis.RedisClient;

import java.net.InetSocketAddress;
import java.security.Security;
import java.util.List;
import java.util.stream.Stream;

/**
 * Runs one of the services behind the gateway. Run more copies of a consumer to share its load.
 * Environment variables:
 *   ROLE                what to run:
 *                         history    stores messages in Cassandra
 *                         fanout     sends messages to all gateways through Redis
 *                         analytics  counts messages per room and user in Redis
 *                         api        answers history and count queries over HTTP
 *   KAFKA_BOOTSTRAP     one or more Kafka addresses, separated by commas (default localhost:9092)
 *   KAFKA_REPLICAS      copies of each topic, used when creating them (default 1)
 *   CASSANDRA_HOST      one or more Cassandra nodes, separated by commas (default localhost)
 *   CASSANDRA_DC        its datacenter (default datacenter1)
 *   CASSANDRA_REPLICAS  copies of each row, used when creating the keyspace (default 1)
 *   REDIS_HOST          Redis address (default localhost)
 *   HTTP_PORT           port of the api role (default 9091)
 */
public class Main {

    private static final String HISTORY = "history";

    public static void main(String[] args) throws Exception {
        // Without this, a failed start leaves the process running and useless: the libraries' own threads keep
        // it alive, so Docker never restarts it.
        Thread.currentThread().setUncaughtExceptionHandler((thread, e) -> {
            e.printStackTrace();
            Runtime.getRuntime().halt(1);
        });
        // Java remembers for 10 s that a name was not found. A crashed service's name can vanish until it is
        // back, so one lookup in between kept live messages waiting long after Redis had returned.
        Security.setProperty("networkaddress.cache.negative.ttl", "1");
        String role = env("ROLE", HISTORY);
        String kafka = env("KAFKA_BOOTSTRAP", "localhost:9092");
        Topics.ensure(kafka, Short.parseShort(env("KAFKA_REPLICAS", "1")));

        switch (role) {
            case HISTORY -> {
                try (MessageStore store = store(); DeadLetters deadLetters = new DeadLetters(kafka)) {
                    EventConsumer history = new EventConsumer(kafka, HISTORY, store::save, deadLetters::add);
                    run(role, history, history);
                }
            }
            case "fanout" -> {
                try (RedisClient redis = redis()) {
                    // The history consumer sets unreadable records aside; there is nothing to send for them.
                    EventConsumer fanout = new EventConsumer(kafka, role, new Fanout(redis)::publish, record -> { });
                    run(role, fanout, fanout);
                }
            }
            case "analytics" -> {
                try (RedisClient redis = redis()) {
                    Counters counters = new Counters(kafka, role, redis);
                    run(role, counters, counters);
                }
            }
            case "api" -> {
                MessageStore store = store();
                Api api = new Api(Integer.parseInt(env("HTTP_PORT", "9091")), store, redis(), kafka, HISTORY);
                Runtime.getRuntime().addShutdownHook(new Thread(api::close));
                System.out.println("api started");
            }
            default -> throw new IllegalArgumentException("ROLE must be history, fanout, analytics or api, not " + role);
        }
    }

    private static void run(String role, Runnable consumer, AutoCloseable stop) {
        Thread main = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                stop.close();
                main.join(15_000); // let the current batch finish
            } catch (Exception e) {
                Thread.currentThread().interrupt();
            }
        }));
        System.out.println(role + " started");
        consumer.run();
    }

    private static MessageStore store() {
        List<InetSocketAddress> nodes = Stream.of(env("CASSANDRA_HOST", "localhost").split(","))
                .map(host -> new InetSocketAddress(host.trim(), 9042)).toList();
        return new MessageStore(nodes,
                env("CASSANDRA_DC", "datacenter1"), Integer.parseInt(env("CASSANDRA_REPLICAS", "1")));
    }

    private static RedisClient redis() {
        return RedisClient.create(env("REDIS_HOST", "localhost"), 6379);
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isEmpty() ? fallback : value;
    }
}
