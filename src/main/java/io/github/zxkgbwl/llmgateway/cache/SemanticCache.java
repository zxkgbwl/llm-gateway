package io.github.zxkgbwl.llmgateway.cache;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

public final class SemanticCache {
    private static final Logger log = LoggerFactory.getLogger(SemanticCache.class);

    public record Lookup(float[] vector, RedisVectorStore.Match nearest, boolean hit) {}

    private final Embedder embedder;
    private final RedisVectorStore store;
    private final double threshold;
    private final Duration ttl;
    private final Duration timeout;
    private final Counter hit, miss, error, skip;
    private final MeterRegistry registry;

    public SemanticCache(Embedder embedder, RedisVectorStore store, double threshold,
                         Duration ttl, Duration timeout, MeterRegistry registry) {
        this.embedder = embedder;
        this.store = store;
        this.threshold = threshold;
        this.ttl = ttl;
        this.timeout = timeout;
        this.hit = registry.counter("gateway.cache.lookups", "layer", "semantic", "result", "hit");
        this.miss = registry.counter("gateway.cache.lookups", "layer", "semantic", "result", "miss");
        this.error = registry.counter("gateway.cache.lookups", "layer", "semantic", "result", "error");
        this.skip = registry.counter("gateway.cache.lookups", "layer", "semantic", "result", "skip");
        this.registry = registry;
    }

    public Mono<Lookup> lookup(String tenant, String model, SemanticScope scope) {
        return Mono.defer(() -> {
            long start = System.nanoTime();   // 每次订阅各自计时
            return embedder.embed(scope.question())
                    .flatMap(vec -> store.nearest(tenant, model, scope.systemHash(), vec)
                            .map(m -> new Lookup(vec, m, m.similarity() >= threshold))
                            .defaultIfEmpty(new Lookup(vec, null, false)))
                    .timeout(timeout)
                    .doOnNext(l -> {
                        (l.hit() ? hit : miss).increment();
                        record(start, l.hit() ? "hit" : "miss");
                        // 校准阈值的原始数据；第 8 周改成 DEBUG
                        log.info("语义缓存 {}：similarity={} question=\"{}\" nearest=\"{}\"",
                                l.hit() ? "命中" : "未命中",
                                l.nearest() == null ? "n/a" : String.format("%.4f", l.nearest().similarity()),
                                scope.question(), l.nearest() == null ? "" : l.nearest().question());
                    })
                    .onErrorResume(e -> {
                        error.increment();
                        record(start, "error");
                        log.warn("语义缓存查询失败，当作未命中：{}", e.toString());
                        return Mono.empty();
                    });
        });
    }

    /** miss 路径的额外开销：embedding + 向量检索的总耗时 */
    private void record(long startNanos, String result) {
        Timer.builder("gateway.cache.semantic.lookup.duration")
                .tag("result", result)
                .publishPercentileHistogram()
                .register(registry)
                .record(System.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
    }

    public void put(String tenant, String model, SemanticScope scope, float[] vec, CachedAnswer answer) {
        store.put(tenant, model, scope, vec, answer, ttl)
                .subscribe(v -> { }, e -> log.warn("语义缓存写入失败：{}", e.toString()));
    }

    /** 不适合语义匹配的请求（多轮等），只计数 */
    public void skipped() {
        skip.increment();
    }
}