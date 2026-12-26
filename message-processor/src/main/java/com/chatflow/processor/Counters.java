package com.chatflow.processor;

import com.chatflow.common.ChatEvent;
import com.chatflow.common.KafkaClients;
import com.chatflow.common.Topics;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.UnifiedJedis;
import redis.clients.jedis.exceptions.JedisException;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Counts messages per room and per user in Redis. Adding to a counter twice gives a wrong total, and
 * Kafka may deliver twice, so Redis also holds how far each partition has been counted. A script moves
 * that position and the counters together, and only from the position the consumer expects. Kafka's own
 * committed offsets are written only so that the usual tools can show the lag.
 *
 * Redis is the only record of what was counted, so if it loses its data, counting restarts from
 * whatever position it still has, as far back as Kafka keeps messages.
 */
public final class Counters implements Runnable, AutoCloseable {

    static final String ROOMS = "stats:rooms";
    static final String USERS = "stats:users";
    static final String OFFSETS = "stats:offsets";

    private static final Logger LOG = LoggerFactory.getLogger(Counters.class);
    private static final long RETRY_MS = 1_000;

    // ARGV: partition, expected position, next position, then (index of KEYS, amount, member) per counter.
    private static final String ADD = """
            if tonumber(redis.call('HGET', KEYS[1], ARGV[1]) or '0') ~= tonumber(ARGV[2]) then return 0 end
            redis.call('HSET', KEYS[1], ARGV[1], ARGV[3])
            for i = 4, #ARGV, 3 do redis.call('ZINCRBY', KEYS[tonumber(ARGV[i])], ARGV[i + 1], ARGV[i + 2]) end
            return 1
            """;

    private final UnifiedJedis redis;
    private final KafkaConsumer<byte[], byte[]> consumer;
    /** Where each partition is believed to be counted up to. Missing means "ask Redis". */
    private final Map<TopicPartition, Long> counted = new HashMap<>();

    public Counters(String bootstrapServers, String groupId, UnifiedJedis redis) {
        this.redis = redis;
        consumer = new KafkaConsumer<>(KafkaClients.config(bootstrapServers, Map.of(
                "group.id", groupId,
                "enable.auto.commit", false,
                "auto.offset.reset", "earliest",
                "session.timeout.ms", 10_000,
                "max.poll.records", 500)), new ByteArrayDeserializer(), new ByteArrayDeserializer());
    }

    /** Runs until {@link #close()}. */
    @Override
    public void run() {
        try (consumer) {
            consumer.subscribe(List.of(Topics.EVENTS), new ConsumerRebalanceListener() {
                @Override public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    counted.keySet().removeAll(partitions);
                }
                @Override public void onPartitionsRevoked(Collection<TopicPartition> partitions) { }
            });
            while (true) {
                try {
                    followRedis();
                    count(consumer.poll(Duration.ofSeconds(1)));
                } catch (JedisException e) {
                    // The last addition may or may not have happened. Only Redis knows.
                    LOG.warn("Redis failed, retrying in {} ms: {}", RETRY_MS, e.toString());
                    counted.clear();
                    Thread.sleep(RETRY_MS);
                }
            }
        } catch (WakeupException closing) {
            // close() was called
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Moves to where Redis says counting stopped, wherever that is not where this consumer thinks it is. */
    private void followRedis() {
        Map<String, String> positions = redis.hgetAll(OFFSETS);
        for (TopicPartition partition : consumer.assignment()) {
            long position = Long.parseLong(positions.getOrDefault(String.valueOf(partition.partition()), "0"));
            Long believed = counted.put(partition, position);
            if (believed == null || believed != position) consumer.seek(partition, position);
        }
    }

    private void count(ConsumerRecords<byte[], byte[]> records) {
        Map<TopicPartition, OffsetAndMetadata> done = new HashMap<>();
        for (TopicPartition partition : records.partitions()) {
            Long from = counted.get(partition);
            if (from == null) continue; // assigned during this poll; followRedis() goes back for these
            List<ConsumerRecord<byte[], byte[]>> batch = records.records(partition);
            long next = batch.getLast().offset() + 1;
            if (add(partition, from, next, batch)) {
                counted.put(partition, next);
                done.put(partition, new OffsetAndMetadata(next));
            } else {
                LOG.warn("{} was not at {} in Redis, starting again from where it is", partition, from);
                counted.remove(partition);
            }
        }
        if (done.isEmpty()) return;
        try {
            consumer.commitSync(done);
        } catch (WakeupException e) {
            throw e;
        } catch (KafkaException e) {
            LOG.warn("Could not report progress to Kafka: {}", e.toString());
        }
    }

    private boolean add(TopicPartition partition, long from, long next, List<ConsumerRecord<byte[], byte[]>> batch) {
        Map<Integer, Integer> rooms = new HashMap<>();
        Map<Integer, Integer> users = new HashMap<>();
        for (ConsumerRecord<byte[], byte[]> record : batch) {
            ChatEvent event;
            try {
                event = ChatEvent.fromJson(new String(record.value(), StandardCharsets.UTF_8));
            } catch (RuntimeException unreadable) {
                continue; // the history consumer sets these aside
            }
            rooms.merge(event.roomId(), 1, Integer::sum);
            users.merge(event.userId(), 1, Integer::sum);
        }
        List<String> args = new ArrayList<>(List.of(
                String.valueOf(partition.partition()), String.valueOf(from), String.valueOf(next)));
        rooms.forEach((room, n) -> args.addAll(List.of("2", String.valueOf(n), String.valueOf(room))));
        users.forEach((user, n) -> args.addAll(List.of("3", String.valueOf(n), String.valueOf(user))));
        return (Long) redis.eval(ADD, List.of(OFFSETS, ROOMS, USERS), args) == 1;
    }

    /** Asks {@link #run()} to stop. Safe from any thread. */
    @Override
    public void close() {
        consumer.wakeup();
    }
}
