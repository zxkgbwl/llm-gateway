package io.github.zxkgbwl.llmgateway.cache;

import io.github.zxkgbwl.llmgateway.cost.PriceTable;
import io.github.zxkgbwl.llmgateway.events.SettlementEvent;
import io.github.zxkgbwl.llmgateway.events.SettlementListener;
import io.github.zxkgbwl.llmgateway.provider.Candidate;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.UUID;

/**
 * 缓存命中的“结算”：没有预扣，也不扣租户 TPM，只留账：
 * settlement 日志（Kafka 发送失败时的兜底）、Kafka 事件、给看板的节省金额。
 *
 * <p>事件：source=CACHE，provider=cache，costNanoUsd=0，savedNanoUsd=没命中时第一候选会收的钱（估算）。
 */
public final class CacheSettler {
    private static final Logger log = LoggerFactory.getLogger(CacheSettler.class);
    private static final Logger settlementLog = LoggerFactory.getLogger("settlement");

    private final PriceTable prices;
    private final MeterRegistry registry;
    private final SettlementListener listener;

    public CacheSettler(PriceTable prices, MeterRegistry registry, SettlementListener listener) {
        this.prices = prices;
        this.registry = registry;
        this.listener = listener;
    }

    /** layer：exact / semantic */
    public void onHit(String tenantId, String model, List<Candidate> candidates, CachedAnswer answer, String layer) {
        String requestId = UUID.randomUUID().toString();
        Long saved = SavedCost.nanoUsd(prices, candidates, answer).orElse(null);

        settlementLog.info("requestId={} tenant={} model={} provider=cache outcome=COMPLETE source=CACHE layer={} reserved=0 cachedUsage=[in={}, out={}] costNanoUsd=0 savedNanoUsd={}",
                requestId, tenantId, model, layer, answer.inputTokens(), answer.outputTokens(), saved);

        // 事件发布失败不能影响回放
        try {
            listener.onSettled(new SettlementEvent(requestId, System.currentTimeMillis(), tenantId, model,
                    "cache", "COMPLETE", "CACHE", 0,
                    answer.inputTokens(), answer.outputTokens(), 0,   // cacheReadTokens 是厂商 prompt caching，和这里无关
                    0L, true, saved, layer));
        } catch (RuntimeException e) {
            log.warn("缓存命中事件回调失败：requestId={}", requestId, e);
        }

        // 给看板用；准确金额以日志 / Kafka 事件为准
        if (saved != null && saved > 0) {
            Counter.builder("gateway.cache.saved.cost").baseUnit("usd")
                    .tag("layer", layer)
                    .register(registry)
                    .increment(saved / 1e9);
        }
    }
}