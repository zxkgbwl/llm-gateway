package io.github.zxkgbwl.llmgateway.routing;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.List;
import java.util.Map;

/**
 * gateway.models：模型别名 → 有序候选列表。按照优先级排序。
 */
@ConfigurationProperties(prefix = "gateway")
public record MapAliasModels(Map<String, List<ProviderModel>> aliasModels) {

    public record ProviderModel(String provider, String model) {}

    public MapAliasModels {
        aliasModels = aliasModels == null ? Map.of() : Map.copyOf(aliasModels);
    }
}

