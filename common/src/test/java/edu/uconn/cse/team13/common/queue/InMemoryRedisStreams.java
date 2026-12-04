package edu.uconn.cse.team13.common.queue;

import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.StreamMessage;
import io.lettuce.core.XReadArgs;
import io.lettuce.core.api.sync.RedisCommands;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Just enough of Redis Streams, held in memory, to drive {@link RedisJobQueue} end to end in tests:
 * XADD, XREADGROUP with {@code >} (one consumer group), XACK with a pending-entries list, and the
 * publish-once Lua script (HGET receipt, else XADD and HSET receipt).
 *
 * <p>Public so other modules' tests can use it through the {@code common} test-jar.
 */
public final class InMemoryRedisStreams {

    final Map<String, List<StreamMessage<String, String>>> streams = new HashMap<>();
    final Map<String, Map<String, String>> hashes = new HashMap<>();
    /** Entries delivered to the group but not acknowledged, per stream. */
    final Map<String, Set<String>> pending = new HashMap<>();
    /** Index of the next undelivered entry, per stream (the group's last-delivered ID). */
    private final Map<String, Integer> delivered = new HashMap<>();
    private long sequence;
    int evalCount;

    /** A real {@link RedisJobQueue} whose Redis calls are served by this fake. */
    public RedisJobQueue newQueue(RedisJobQueueConfig config) {
        return new RedisJobQueue(config, commands());
    }

    @SuppressWarnings("unchecked")
    RedisCommands<String, String> commands() {
        return (RedisCommands<String, String>) Proxy.newProxyInstance(
                RedisCommands.class.getClassLoader(),
                new Class<?>[]{RedisCommands.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "xgroupCreate" -> "OK";
                    case "xadd" -> xadd((String) args[0], (Map<String, String>) args[1]);
                    case "xreadgroup" -> xreadgroup((XReadArgs.StreamOffset<String>[]) args[args.length - 1]);
                    case "xack" -> xack((String) args[0], (String[]) args[2]);
                    case "eval" -> publishOnce((ScriptOutputType) args[1], (String[]) args[2], (String[]) args[3]);
                    default -> throw new UnsupportedOperationException("Unexpected call: " + method.getName());
                });
    }

    /** Appends a raw entry, as a misbehaving producer could. */
    public String xadd(String key, Map<String, String> body) {
        String id = (++sequence) + "-0";
        streams.computeIfAbsent(key, k -> new ArrayList<>())
                .add(new StreamMessage<>(key, id, new LinkedHashMap<>(body)));
        return id;
    }

    public List<StreamMessage<String, String>> entries(String key) {
        return streams.getOrDefault(key, List.of());
    }

    /** Entry IDs delivered to the consumer group but not yet acknowledged. */
    public Set<String> pendingIds(String key) {
        return pending.getOrDefault(key, Set.of());
    }

    private List<StreamMessage<String, String>> xreadgroup(XReadArgs.StreamOffset<String>[] offsets) {
        String key = offsets[0].getName();
        List<StreamMessage<String, String>> entries = entries(key);
        int next = delivered.getOrDefault(key, 0);
        if (next >= entries.size()) {
            return List.of();
        }
        StreamMessage<String, String> message = entries.get(next);
        delivered.put(key, next + 1);
        pending.computeIfAbsent(key, k -> new LinkedHashSet<>()).add(message.getId());
        return List.of(message);
    }

    private Long xack(String key, String[] ids) {
        long acked = 0;
        for (String id : ids) {
            if (pending.getOrDefault(key, new LinkedHashSet<>()).remove(id)) {
                acked++;
            }
        }
        return acked;
    }

    private String publishOnce(ScriptOutputType type, String[] keys, String[] argv) {
        if (type != ScriptOutputType.VALUE) {
            throw new IllegalArgumentException("expected VALUE output");
        }
        evalCount++;
        Map<String, String> receipts = hashes.computeIfAbsent(keys[1], k -> new HashMap<>());
        String existing = receipts.get(argv[0]);
        if (existing != null) {
            return existing;
        }
        Map<String, String> body = new LinkedHashMap<>();
        for (int i = 1; i + 1 < argv.length; i += 2) {
            body.put(argv[i], argv[i + 1]);
        }
        String id = xadd(keys[0], body);
        receipts.put(argv[0], id);
        return id;
    }
}
