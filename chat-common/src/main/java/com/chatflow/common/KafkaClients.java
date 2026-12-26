package com.chatflow.common;

import java.util.HashMap;
import java.util.Map;

/** Settings that every producer, consumer and admin client shares. */
public final class KafkaClients {

    private KafkaClients() { }

    /** @param more what this client needs on top */
    public static Map<String, Object> config(String bootstrapServers, Map<String, Object> more) {
        Map<String, Object> config = new HashMap<>(more);
        config.put("bootstrap.servers", bootstrapServers);
        // How long to try to connect to a broker that does not answer (default 10 s, then up to 30 s). A client
        // that is waiting for a dead broker may not ask the others who took over, and by the time it did,
        // messages had passed their 10 s limit and were refused.
        config.put("socket.connection.setup.timeout.ms", 1_000L);
        config.put("socket.connection.setup.timeout.max.ms", 2_000L);
        return config;
    }
}
