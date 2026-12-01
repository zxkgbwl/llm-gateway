package io.github.zxkgbwl.llmgateway.routing;

import io.github.zxkgbwl.llmgateway.provider.Candidate;

import java.util.Optional;

/**
 * 候选的实时负载信号：推理感知路由的扩展点（目前没有策略使用）。
 *
 * <p>托管 API（Gemini / Claude）不暴露内部负载，所以默认实现返回空；
 * 接入自建推理服务（vLLM 等）后，实现它来读队列深度和显存占用，
 * 再写一个 InferenceAwareStrategy 通过构造函数注入使用，RoutingStrategy 的签名不用改。
 */
public interface LoadSource {

    /** 拿不到负载（托管 API 通常拿不到）时返回 empty，策略要按“未知”处理 */
    Optional<Load> load(Candidate candidate);

    /**
     * @param queuedRequests 排队中的请求数（反映 prefill 前要等多久）
     * @param kvCacheUsage   KV cache 占用比例 0~1（越满越难再接新请求，细节留到 vLLM 阶段）
     */
    record Load(int queuedRequests, double kvCacheUsage) {
    }

    /** 什么信号都没有 */
    LoadSource NONE = candidate -> Optional.empty();
}