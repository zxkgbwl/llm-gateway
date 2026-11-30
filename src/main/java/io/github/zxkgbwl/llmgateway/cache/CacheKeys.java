package io.github.zxkgbwl.llmgateway.cache;

import io.github.zxkgbwl.llmgateway.common.ChatRequest;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * 精确缓存 key = SHA-256(租户 + 请求的模型名 + maxTokens + 每条消息的角色和内容)。
 *
 * <p>必须带租户：跨租户命中等于把 A 的回答给了 B。
 * 用请求里的模型名（可能是别名），不用实际服务的候选：命中前还不知道会是哪个候选。
 * 每个字段加长度前缀，避免 "ab"+"c" 和 "a"+"bc" 拼出同一个串。不做归一化，模糊匹配交给语义层。
 */


public final class CacheKeys {

    private CacheKeys() {}

    public static String exact(String tenantId, ChatRequest r) {
        StringBuilder sb = new StringBuilder();
        append(sb, tenantId);
        append(sb, r.model());
        append(sb, String.valueOf(r.maxTokens()));

        for (ChatRequest.Message m: r.messages()) {
            append(sb, m.role().name());
            append(sb, String.valueOf(m.content()));
        }
        return sha256Hex(sb.toString());

    }

    //原字符+s的长度+：+s+|
    static void append(StringBuilder sb, String s) {
        sb.append(s.length()).append(':').append(s).append('|');
    }

    static String sha256Hex(String s) {
        try {
            byte[] d = MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(d);

        }catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e) ;//不会发生， JDK 必带sha-256
        }
    }
}
