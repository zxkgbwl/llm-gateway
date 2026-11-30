package io.github.zxkgbwl.llmgateway.cache;

import ch.qos.logback.core.status.Status;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.reactive.RedisReactiveCommands;
import io.lettuce.core.codec.ByteArrayCodec;
import io.lettuce.core.output.NestedMultiOutput;
import io.lettuce.core.output.StatusOutput;
import io.lettuce.core.protocol.CommandArgs;
import io.lettuce.core.protocol.ProtocolKeyword;
import reactor.core.publisher.Mono;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;


/**
 * Redis 8 向量索引：每条缓存是一个 HASH（cache:sem:{uuid}），带 TTL，过期后自动从索引里消失。
 *
 * <p>Spring Boot 3.5 自带的 Lettuce 没有 RediSearch API，用 dispatch 发原始命令。
 * 连接必须是 RESP2：FT.SEARCH 在 RESP3 下返回的是另一种 map 结构。
 */
public class RedisVectorStore {
    static final String INDEX = "idx:cache:sem";
    static final String PREFIX = "cache:sem:";

    private enum Ft implements ProtocolKeyword {
        CREATE("FT.CREATE"),
        SEARCH("FT.SEARCH");

        private final byte[] bytes;

        Ft(String command) {
            this.bytes = command.getBytes(StandardCharsets.US_ASCII);
        }

        @Override
        public byte[] getBytes() {
            return bytes;
        }
    }

    public record Match(String question, CachedAnswer answer, double similarity) {

    }

    private final RedisReactiveCommands<byte[], byte[]> redis;
    private final int dims;

    public RedisVectorStore(StatefulRedisConnection<byte[], byte[]> connection, int dims) {
        this.redis = connection.reactive();
        this.dims = dims;
    }


    /** 建立索引；已存在就跳过。
     * 如果将来改了维度要先手动 FT.DROPINDEX idx:cache:sem 再重启 */
    public Mono<Void> ensureIndex() {
        CommandArgs<byte[], byte[]> args = args().add(INDEX)
                .add("ON").add("HASH").add("PREFIX").add(1).add(PREFIX)
                .add("SCHEMA")
                .add("tenant").add("TAG")
                .add("model").add("TAG")
                .add("sys").add("TAG")
                .add("vec").add("VECTOR").add("HNSW").add(6)
                .add("TYPE").add("FLOAT32").add("DIM").add(dims).add("DISTANCE_METRIC").add("COSINE");

        return redis.dispatch(Ft.CREATE, new StatusOutput<>(ByteArrayCodec.INSTANCE), args)
                .then()
                .onErrorResume( e -> String.valueOf(e.getMessage()).contains("Index already exists"),
                        e -> Mono.empty());


    }


    public Mono<Void> put(String tenant, String model, SemanticScope scope, float[] vec,
                          CachedAnswer answer, Duration ttl) {
        byte[] key = bytes(PREFIX + UUID.randomUUID());
        Map<byte[], byte[]> h = new LinkedHashMap<>();
        h.put(bytes("tenant"), bytes(tenant));
        h.put(bytes("model"), bytes(model));
        h.put(bytes("sys"), bytes(scope.systemHash()));
        h.put(bytes("vec"), toBlob(vec));
        h.put(bytes("question"), bytes(scope.question()));   // 排查误命中用
        h.put(bytes("text"), bytes(answer.text()));
        h.put(bytes("in"), bytes(String.valueOf(answer.inputTokens())));
        h.put(bytes("out"), bytes(String.valueOf(answer.outputTokens())));
        return redis.hset(key, h).then(redis.expire(key, ttl)).then();
    }

    /** 同租户、同模型、同 system 范围内最近的一条；范围内没有数据时为空 */
    public Mono<Match> nearest(String tenant, String model, String systemHash, float[] vec) {
        String query = "(@tenant:{" + escapeTag(tenant) + "} @model:{" + escapeTag(model)
                + "} @sys:{" + systemHash + "})=>[KNN 1 @vec $blob AS dist]";
        CommandArgs<byte[], byte[]> args = args().add(INDEX).add(query)
                .add("PARAMS").add(2).add("blob").add(toBlob(vec))
                .add("SORTBY").add("dist")
                .add("RETURN").add(5).add("dist").add("question").add("text").add("in").add("out")
                .add("LIMIT").add(0).add(1)
                .add("DIALECT").add(2);
        return redis.<Object>dispatch(Ft.SEARCH, new NestedMultiOutput<>(ByteArrayCodec.INSTANCE), args)
                .collectList()
                .flatMap(items -> Mono.justOrEmpty(parse(items)));
    }


    /** RESP2 的 FT.SEARCH 结果：[总数, key, [字段, 值, ...]] */
    private static Match parse(List<Object> items) {
        // dispatch 可能整体发一个 List，也可能拆开逐个发，两种都兼容
        List<?> r = items.size() == 1 && items.get(0) instanceof List<?> whole ? whole : items;
        if (r.size() < 3 || !(r.get(2) instanceof List<?> fields)) return null;
        Map<String, String> f = new HashMap<>();
        for (int i = 0; i + 1 < fields.size(); i += 2) {
            f.put(str(fields.get(i)), str(fields.get(i + 1)));
        }
        CachedAnswer answer = new CachedAnswer(f.get("text"),
                Integer.parseInt(f.get("in")), Integer.parseInt(f.get("out")));
        return new Match(f.get("question"), answer, 1 - Double.parseDouble(f.get("dist")));
    }


    /** TAG 查询里非字母数字要转义，如 gemini-3.1-flash-lite、qwen2.5:0.5b */
    static String escapeTag(String s) {
        StringBuilder sb = new StringBuilder();
        for (char c : s.toCharArray()) {
            if (!Character.isLetterOrDigit(c) && c != '_') sb.append('\\');
            sb.append(c);
        }
        return sb.toString();
    }

    /** FLOAT32 小端字节序，Redis 向量字段要求的格式 */
    static byte[] toBlob(float[] v) {
        ByteBuffer buf = ByteBuffer.allocate(v.length * 4).order(ByteOrder.LITTLE_ENDIAN);
        for (float x : v) buf.putFloat(x);
        return buf.array();
    }


    private static CommandArgs<byte[], byte[]> args() {
        return new CommandArgs<>(ByteArrayCodec.INSTANCE);
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static String str(Object o) {
        return o instanceof  byte[] b ? new String(b, StandardCharsets.UTF_8) : String.valueOf(o);
    }
}
