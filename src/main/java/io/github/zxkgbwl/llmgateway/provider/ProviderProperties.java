package io.github.zxkgbwl.llmgateway.provider;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * gateway.providers：厂商名 → 连接配置。key 就是厂商名，价格表、fallback-providers、别名、日志都引用它。
 * 用 map 而不是 list：profile 文件（如 application-loadtest.yml）可以只追加一个厂商，不用重复整个列表。
 */
@ConfigurationProperties(prefix = "gateway")
public record ProviderProperties(Map<String, ProviderConfig> providers) {

    /**
     * @param type     协议类型：gemini | anthropic | openai（openai 指 OpenAI 兼容协议，Ollama 也用它）
     */
    public record ProviderConfig(String type, String baseUrl, String apiKey) {

    }

    public ProviderProperties {
        providers = providers == null ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(providers));
    }
}