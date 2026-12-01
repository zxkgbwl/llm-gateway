package io.github.zxkgbwl.llmgateway.routing;

import io.github.zxkgbwl.llmgateway.cost.PriceTable;
import io.github.zxkgbwl.llmgateway.provider.Candidate;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Set;

/**
 * 按估算成本从低到高排序。
 *
 * <p>估算 = 输入估算 + max_tokens 作为输出上界，和预扣同一口径，按最坏情况比较。
 * 降级层（gateway.routing.fallback-providers，如本地 Ollama）不参与比较，固定排最后：
 * 它的价格可以是 0，但角色是兜底，不是“最便宜的首选”。
 * 没配价格的非降级候选排在有价格的后面；成本相同时保持配置顺序（List.sort 是稳定排序）。
 */
public final class CheapestFirstStrategy implements RoutingStrategy {
    private final PriceTable prices;
    private final Set<String> fallbackProviders;

    public CheapestFirstStrategy(PriceTable prices, Set<String> fallbackProviders) {
        this.prices = prices;
        this.fallbackProviders = fallbackProviders;
    }

    @Override
    public List<Candidate> order(RequestProfile profile, List<Candidate> candidates) {
        List<Candidate> primary = new ArrayList<>();
        List<Candidate> fallback = new ArrayList<>();
        for (Candidate c : candidates) {
            (fallbackProviders.contains(c.adapter().providerName()) ? fallback : primary).add(c);
        }
        primary.sort(Comparator.comparingLong((Candidate c) -> estimate(profile, c)));
        primary.addAll(fallback);
        return primary;
    }

    private long estimate(RequestProfile profile, Candidate c) {
        return prices.find(c)
                .map(p -> p.costNanoUsd(profile.estimatedInputTokens(), profile.maxTokens(), 0))
                .orElse(Long.MAX_VALUE);
    }
}