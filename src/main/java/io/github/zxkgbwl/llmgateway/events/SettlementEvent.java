package io.github.zxkgbwl.llmgateway.events;


/**
 * 一次结算的事件：token 对账 + 成本。发到 Kafka，key = tenantId。
 *
 * <p>时间用 epoch 毫秒，避免序列化格式的分歧；成本单位纳美元，未计价时为 null。
 */
public record SettlementEvent(
        String requestId,
        long timestampMs,
        String tenantId,
        String model,          // 客户端请求的模型名（可能是别名）
        String provider,       // 实际服务的候选 provider:model；没打到上游为 none；缓存命中为 cache
        String outcome,        // COMPLETE / ERROR / CANCEL
        String source,         // USAGE / ESTIMATED / REFUNDED / CACHE
        int reserved,
        int inputTokens,
        int outputTokens,
        int cacheReadTokens,
        Long costNanoUsd,      // 缓存命中记 0；算不出来为 null
        boolean costEstimated, // 缓存命中恒为 true（savedNanoUsd 是估算）
        Long savedNanoUsd,     // 仅缓存命中：没命中时原本会花的钱；其余为 null
        String cacheLayer) {   // 仅缓存命中：exact / semantic；其余为 null
}