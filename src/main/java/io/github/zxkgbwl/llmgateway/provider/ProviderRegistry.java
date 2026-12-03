package io.github.zxkgbwl.llmgateway.provider;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 从 gateway.providers 创建出来的厂商集合：厂商名 → adapter。
 * 厂商名会出现在请求的 provider/model 里，所以不能含 "/"。配错一律启动即失败。
 */
public record ProviderRegistry(Map<String, ProtocolAdapter> byProvider) {

    public static ProviderRegistry from(ProviderProperties properties) {
        if (properties.providers().isEmpty()) {
            throw new IllegalStateException("gateway.providers is empty");
        }
        Map<String, ProtocolAdapter> byProvider = new LinkedHashMap<>();
        properties.providers().forEach((name, config) -> {
            if (name.isBlank() || name.contains("/")) {
                throw new IllegalStateException("gateway.providers." + name + ": 厂商名不能为空或包含 '/'");
            }
            byProvider.put(name, create(name, config));
        });
        return new ProviderRegistry(Map.copyOf(byProvider));
    }

    private static ProtocolAdapter create(String name, ProviderProperties.ProviderConfig config) {
        String where = "gateway.providers." + name;
        if (config == null || isBlank(config.type())) {
            throw new IllegalStateException(where + ".type is required (gemini | anthropic | openai)");
        }
        if (isBlank(config.baseUrl())) {
            throw new IllegalStateException(where + ".base-url is required");
        }
        if (isBlank(config.apiKey())) {
            throw new IllegalStateException(where + ".api-key is required (a local server that ignores the key still needs a dummy value)");
        }
        return switch (config.type()) {
            case "gemini" -> new GeminiAdapter(name, config.baseUrl(), config.apiKey());
            case "anthropic" -> new AnthropicAdapter(name, config.baseUrl(), config.apiKey());
            case "openai" -> new OpenAiAdapter(name, config.baseUrl(), config.apiKey());
            default -> throw new IllegalStateException(where + ".type: unknown '" + config.type()
                    + "', expected gemini | anthropic | openai");
        };
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }
}