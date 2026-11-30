package io.github.zxkgbwl.llmgateway.cache;

import io.lettuce.core.ClientOptions;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.codec.ByteArrayCodec;
import io.lettuce.core.protocol.ProtocolVersion;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/** 需要 Docker Desktop；redis:8 自带向量检索 */
@Testcontainers
class SemanticCacheTest {

    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>("redis:8").withExposedPorts(6379);

    // 4 维而不是768维假向量：Q1 和 Q2 的余弦约 0.99，Q1 和 Q3 为 0
    static final String Q1 = "how do I return an item";
    static final String Q2 = "how can I send this back";
    static final String Q3 = "what's the weather today";
    static final Map<String, float[]> VECTORS = Map.of(
            Q1, new float[]{1f, 0f, 0f, 0f},
            Q2, new float[]{0.99f, 0.141f, 0f, 0f},
            Q3, new float[]{0f, 1f, 0f, 0f});

    static RedisClient client;
    static SemanticCache cache;

    @BeforeAll
    static void setUp() {
        client = RedisClient.create(RedisURI.create(REDIS.getHost(), REDIS.getMappedPort(6379)));
        client.setOptions(ClientOptions.builder().protocolVersion(ProtocolVersion.RESP2).build());
        RedisVectorStore store = new RedisVectorStore(client.connect(ByteArrayCodec.INSTANCE), 4);
        store.ensureIndex().block();
        Embedder fake = text -> Mono.just(VECTORS.get(text));
        cache = new SemanticCache(
                fake,
                store,
                0.95,
                Duration.ofMinutes(5),
                Duration.ofSeconds(5),
                new SimpleMeterRegistry());
    }

    @AfterAll
    static void tearDown() {
        client.shutdown();
    }

    @Test
    void similarQuestionHits_unrelatedMisses() {
        SemanticScope s1 = new SemanticScope("sys", Q1);
        SemanticCache.Lookup first = cache.lookup("demo", "flash", s1).block();
        assertFalse(first.hit());
        cache.put("demo", "flash", s1, first.vector(), new CachedAnswer("Use the returns page.", 10, 5));
        sleep();

        SemanticCache.Lookup similar = cache.lookup("demo", "flash", new SemanticScope("sys", Q2)).block();
        assertTrue(similar.hit());
        assertEquals("Use the returns page.", similar.nearest().answer().text());

        SemanticCache.Lookup unrelated = cache.lookup("demo", "flash", new SemanticScope("sys", Q3)).block();
        assertFalse(unrelated.hit());
    }

    @Test
    void otherTenantNeverSeesTheEntry() {
        SemanticScope s1 = new SemanticScope("sys2", Q1);
        cache.put("tenant-a", "flash", s1, VECTORS.get(Q1), new CachedAnswer("A's answer", 1, 1));
        sleep();

        SemanticCache.Lookup other = cache.lookup("tenant-b", "flash", new SemanticScope("sys2", Q1)).block();
        assertFalse(other.hit());
        assertNull(other.nearest());
    }

    /** put 是 fire-and-forget，等它落地 */
    private static void sleep() {
        try { Thread.sleep(200); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}