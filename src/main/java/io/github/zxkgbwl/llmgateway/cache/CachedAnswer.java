package io.github.zxkgbwl.llmgateway.cache;

import io.github.zxkgbwl.llmgateway.provider.Usage;

/**
 * 缓存已经完成的答案和token消耗，和key 配对使用。只存正常结束（STOP）且非空的回答。
 * 字段拍平成基本类型：以 JSON 存 Redis，不依赖 Usage 的构造器形态。
 */
public record CachedAnswer(String text, int inputTokens, int outputTokens) {
    public static CachedAnswer of(String text, Usage usage) {
        return usage == null
                ? new CachedAnswer(text, 0, 0)
                : new CachedAnswer(text, usage.inputTokens(), usage.outputTokens());
    }

    public Usage toUsage() {
        return new Usage(inputTokens, outputTokens);
    }

}
