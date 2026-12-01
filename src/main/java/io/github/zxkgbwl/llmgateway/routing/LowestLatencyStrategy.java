package io.github.zxkgbwl.llmgateway.routing;

import io.github.zxkgbwl.llmgateway.provider.Candidate;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Set;

/**
 * 按上游 TTFT 的 EWMA 从低到高排序。
 *
 * <p>降级层（gateway.routing.fallback-providers）不参与竞争，固定排最后，
 * 否则本地小模型延迟低，会把所有流量吸走。
 * 还没有样本的候选按 0 处理（乐观），所以会先被试一次，之后有了真实数据再排。
 */
public final class LowestLatencyStrategy implements RoutingStrategy {
    private final Set<String> fallbackProviders;
    private final LatencyTracker latency;

    public LowestLatencyStrategy(Set<String> fallbackProviders, LatencyTracker latency) {
        this.fallbackProviders = fallbackProviders;
        this.latency = latency;
    }

    @Override
    public List<Candidate> order(RequestProfile profile, List<Candidate> candidates) {
        List<Candidate> primary = new ArrayList<>();
        List<Candidate> fallback = new ArrayList<>();
        for (Candidate c : candidates) {
            (fallbackProviders.contains(c.adapter().providerName()) ? fallback : primary).add(c);
        }
        primary.sort(Comparator.comparingDouble((Candidate c) -> latency.ewmaNanos(c.key()).orElse(0.0)));
        primary.addAll(fallback);
        return primary;
    }
}