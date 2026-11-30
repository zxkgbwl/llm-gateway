package io.github.zxkgbwl.llmgateway.cache;

import io.github.zxkgbwl.llmgateway.common.ChatRequest;
import io.micrometer.core.instrument.MeterRegistry;
import reactor.core.publisher.Mono;

import java.util.Optional;
import java.util.function.Consumer;

/*缓存协调器 调用顺序： Exact Cache → Semantic Cache → LLM
* */
public final class ResponseCache {
    private final ExactCache exact;
    private final SemanticCache semantic;
    private final MeterRegistry registry;

    public ResponseCache(ExactCache exact, SemanticCache semantic, MeterRegistry registry) {
        this.exact = exact;
        this.semantic = semantic;
        this.registry = registry;
    }

    public Mono<CacheLookup> lookup(String tenantId, ChatRequest req, boolean bypass) {
        if (bypass) return Mono.just(CacheLookup.bypass());
        String key = CacheKeys.exact(tenantId, req);
        return exact.get(key)
                .map(a -> CacheLookup.hit("hit-exact", a))
                .switchIfEmpty(Mono.defer(() -> semanticOrMiss(tenantId, req, key)))
                .doOnNext(this::countSaved);
    }

    /** 命中省下的 token：看板上和上游实际消耗的 token 对照 */
    private void countSaved(CacheLookup l) {
        if (!l.isHit()) return;
        registry.counter("gateway.cache.saved.tokens", "layer", l.result(), "type", "input")
                .increment(l.answer().inputTokens());
        registry.counter("gateway.cache.saved.tokens", "layer", l.result(), "type", "output")
                .increment(l.answer().outputTokens());
    }

    private Mono<CacheLookup> semanticOrMiss(String tenantId, ChatRequest req, String key) {
        Consumer<CachedAnswer> exactOnly = a -> exact.put(key, a);
        if (semantic == null) return Mono.just(CacheLookup.miss(exactOnly));

        Optional<SemanticScope> scope = SemanticScope.of(req).filter(s ->
                SemanticPolicy.eligible(s.question()));

        if (scope.isEmpty()) {
            semantic.skipped();
            return Mono.just(CacheLookup.miss(exactOnly));
        }

        SemanticScope s = scope.get();
        return semantic.lookup(tenantId, req.model(), s)
                .map(l -> l.hit()
                        ? CacheLookup.hit("hit-semantic", l.nearest().answer())
                        : CacheLookup.miss(exactOnly.andThen(
                        a -> semantic.put(tenantId, req.model(), s, l.vector(), a))))
                // embedding 或 Redis 出错：只写精确缓存
                .defaultIfEmpty(CacheLookup.miss(exactOnly));
    }



}
