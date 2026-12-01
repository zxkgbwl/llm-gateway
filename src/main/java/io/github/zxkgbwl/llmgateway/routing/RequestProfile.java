package io.github.zxkgbwl.llmgateway.routing;

/**
 * 一次路由决策的输入。
 *
 * @param model                客户端请求的模型名（别名）
 * @param estimatedInputTokens 输入估算（和 TPM 预扣用同一个估算值）
 * @param maxTokens            已填好默认值的 max_tokens，作为输出的上界
 */
public record RequestProfile(String model, int estimatedInputTokens, int maxTokens) {
}
