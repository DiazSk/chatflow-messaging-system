package com.chatflow.gateway;

import com.chatflow.common.Topics;
import com.sun.net.httpserver.HttpServer;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.Security;

/**
 * Starts the gateway. Environment variables:
 *   KAFKA_BOOTSTRAP  Kafka address (default localhost:9092)
 *   KAFKA_REPLICAS   copies of each topic, used when creating them (default 1)
 *   REDIS_HOST       Redis address (default localhost)
 *   WS_PORT          WebSocket port (default 8080)
 *   HTTP_PORT        health check port (default 8081)
 */
public class Main {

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
        String kafka = env("KAFKA_BOOTSTRAP", "localhost:9092");
        Topics.ensure(kafka, Short.parseShort(env("KAFKA_REPLICAS", "1")));

        EventPublisher publisher = new EventPublisher(kafka);
        ChatServer server = new ChatServer(Integer.parseInt(env("WS_PORT", "8080")), publisher,
                env("REDIS_HOST", "localhost"), 6379);
        server.start();

        HttpServer http = HttpServer.create(new InetSocketAddress(Integer.parseInt(env("HTTP_PORT", "8081"))), 0);
        http.createContext("/health", exchange -> {
            byte[] body = String.format("{\"status\":\"healthy\",\"received\":%d,\"saved\":%d,\"errors\":%d,\"live\":%b}",
                    server.getTotalReceived(), server.getTotalPublished(), server.getTotalErrors(), server.isDeliveringLive())
                    .getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            try (var out = exchange.getResponseBody()) {
                out.write(body);
            }
        });
        http.start();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            http.stop(0);
            publisher.close(); // first, so replies for events in flight still reach their clients
            try {
                server.stop(1_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isEmpty() ? fallback : value;
    }
}
