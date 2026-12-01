package io.github.zxkgbwl.llmgateway.routing;

import java.util.OptionalDouble;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 每个候选（provider:model）的上游 TTFT 滚动平均（EWMA），单位纳秒。
 *
 * <p>只用正常完成的流喂数据（StreamMetrics.record）；每实例内存，不共享。
 * 已知局限：没被选中的候选不会再有新样本，慢过一次就可能长期被排后；长 prompt 会抬高均值。
 */

public final class LatencyTracker {
    /** 新样本权重：越大越灵敏，越小越平滑 */
    private static final double ALPHA = 0.2;

    private final ConcurrentHashMap<String, Double> ewma = new ConcurrentHashMap<>();

    public void record(String key, long nanos) {
        ewma.merge(key, (double)nanos, (old, cur) -> old + ALPHA * (cur - old));
    }

    public OptionalDouble ewmaNanos(String key) {
        Double v = ewma.get(key);
        return v == null ? OptionalDouble.empty() : OptionalDouble.of(v);
    }

}
