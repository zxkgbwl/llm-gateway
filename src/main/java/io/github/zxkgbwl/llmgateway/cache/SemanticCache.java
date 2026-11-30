package io.github.zxkgbwl.llmgateway.cache;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;

import java.time.Duration;

public final class SemanticCache {
    private static final Logger log = LoggerFactory.getLogger(SemanticCache.class);

    public record Lookup(float[] vector, RedisVectorStore.Match nearest, boolean hit) {}

    private final Embedder embedder;
    private final RedisVectorStore store;
    private final double threshold;
    private final Duration ttl;
    private final Duration timeout;
    private final Counter hit, miss, error, skip;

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
    }

    public Mono<Lookup> lookup(String tenant, String model, SemanticScope scope) {
        return embedder.embed(scope.question())
                .flatMap(vec -> store.nearest(tenant, model, scope.systemHash(), vec)
                        .map(m -> new Lookup(vec, m, m.similarity() >= threshold))
                        .defaultIfEmpty(new Lookup(vec, null, false)))
                .timeout(timeout)
                .doOnNext(l -> {
                    (l.hit() ? hit : miss).increment();
                    // 校准阈值的原始数据；第 8 周改成 DEBUG
                    log.info("语义缓存 {}：similarity={} question=\"{}\" nearest=\"{}\"",
                            l.hit() ? "命中" : "未命中",
                            l.nearest() == null ? "n/a" : String.format("%.4f", l.nearest().similarity()),
                            scope.question(), l.nearest() == null ? "" : l.nearest().question());
                })
                .onErrorResume(e -> {
                    error.increment();
                    log.warn("语义缓存查询失败，当作未命中：{}", e.toString());
                    return Mono.empty();
                });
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