package io.github.zxkgbwl.llmgateway.cache;


import io.github.zxkgbwl.llmgateway.common.ChatRequest;

import java.util.Optional;

/**
 * 语义缓存的范围：system prompt 的哈希 + 唯一的用户问题。
 *
 * <p>只接受单轮：任意条 system + 恰好一条 user，不能有 assistant。
 * 多轮对话里同一句话的含义取决于上下文，不做语义匹配（仍可走精确缓存）。
 * system 只比“是否完全相同”，所以取哈希当 TAG；没有 system 时是空串的哈希。
 */
public record SemanticScope(String systemHash, String question) {


    public static Optional<SemanticScope> of(ChatRequest r) {
        StringBuilder system = new StringBuilder();
        String question = null;

        for (ChatRequest.Message m : r.messages()) {
            switch(m.role()) {
                case SYSTEM -> CacheKeys.append(system, String.valueOf(m.content()));
                case USER -> {
                    if (question != null) return Optional.empty();
                    question = m.content();
                }
                case ASSISTANT ->  {
                    return Optional.empty();
                }
            }
        }

        if (question == null || question.isEmpty()) return Optional.empty();
        return Optional.of(new SemanticScope(CacheKeys.sha256Hex(system.toString()), question));
    }
}
