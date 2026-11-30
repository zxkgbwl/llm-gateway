package io.github.zxkgbwl.llmgateway.cache;

import io.github.zxkgbwl.llmgateway.cost.PriceTable;
import io.github.zxkgbwl.llmgateway.provider.Candidate;

import java.util.List;
import java.util.Optional;

/**
 * 命中省下的钱 = 缓存里记的 input/output token × 别名第一候选的价格。
 *
 * <p>是估算：没命中时实际服务的可能是降级候选，输出长度也可能不同。
 * 取第一候选是因为它是"正常情况下"会服务的那个。价格表里没有该候选就返回空，不猜。
 */
public final class SavedCost {
    private SavedCost() {}

    public static Optional<Long> nanoUsd(PriceTable prices, List<Candidate> candidates, CachedAnswer answer) {
        if (candidates.isEmpty()) return Optional.empty();
        return prices.find(candidates.get(0))
                .map(p -> p.costNanoUsd(answer.inputTokens(), answer.outputTokens(), 0));
    }
}