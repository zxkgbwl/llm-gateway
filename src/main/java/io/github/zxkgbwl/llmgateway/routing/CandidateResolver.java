package io.github.zxkgbwl.llmgateway.routing;

import io.github.zxkgbwl.llmgateway.common.InvalidRequestException;
import io.github.zxkgbwl.llmgateway.cost.PriceTable;
import io.github.zxkgbwl.llmgateway.provider.Candidate;
import io.github.zxkgbwl.llmgateway.provider.ProtocolAdapter;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 把请求里的 model 字段解析成有序候选列表，只有两种写法：
 * 1. 别名（如 flash）：网关决定厂商和模型，候选链支持故障切换；
 * 2. provider/model（如 gemini/gemini-3.1-flash-lite）：客户端点名厂商和模型，只有一个候选，不跨厂商切换。
 * 其他写法（包括不带厂商的裸模型名）一律 400。
 */
public final class CandidateResolver {
    private final Map<String, ProtocolAdapter> byProvider;
    private final PriceTable prices;
    private final Map<String, List<Candidate>> aliases;

    public CandidateResolver(Map<String, ProtocolAdapter> byProvider,
                             Map<String, List<MapAliasModels.ProviderModel>> aliasModels,
                             PriceTable prices) {

        this.byProvider = Map.copyOf(byProvider);
        this.prices = prices;

        // 启动时就把别名解析成候选，配错了直接启动失败，不要等到请求时才发现
        Map<String, List<Candidate>> resolved = new HashMap<>();
        aliasModels.forEach((alias, configs) -> {
            // 别名里有 "/" 会和 provider/model 的写法混淆
            if (alias.isBlank() || alias.contains("/")) {
                throw new IllegalStateException("gateway.alias-models." + alias + ": 别名不能为空或包含 '/'");
            }
            if (configs == null || configs.isEmpty()) {
                throw new IllegalStateException("gateway.alias-models." + alias + " has no candidates");
            }
            resolved.put(alias, configs.stream().map(config -> {
                ProtocolAdapter adapter = byProvider.get(config.provider());
                if (adapter == null) {
                    throw new IllegalStateException("gateway.alias-models." + alias
                            + ": unknown provider '" + config.provider() + "', known: " + byProvider.keySet());
                }
                return new Candidate(adapter, config.model());
            }).toList());
        });
        this.aliases = Map.copyOf(resolved);
    }

    public List<Candidate> resolve(String model) {
        if (model == null || model.isBlank()) {
            throw new InvalidRequestException("model is required");
        }
        List<Candidate> alias = aliases.get(model);
        if (alias != null) {
            return alias;
        }
        // 只按第一个 "/" 切：Ollama 的模型名自带斜杠（hf.co/xxx/yyy），右半部分原样交给上游
        int slash = model.indexOf('/');
        if (slash <= 0 || slash == model.length() - 1) {
            throw new InvalidRequestException(
                    "Unsupported model: " + model + ". Use an alias or the form provider/model");
        }
        String provider = model.substring(0, slash);
        ProtocolAdapter adapter = byProvider.get(provider);
        if (adapter == null) {
            throw new InvalidRequestException("Unknown provider: " + provider);
        }
        String upstreamModel = model.substring(slash + 1);
        // 显式写法必须是配过价格的模型：否则成本不可计、也可能白打一次上游 404
        if (!prices.has(provider, upstreamModel)) {
            throw new InvalidRequestException("Unknown model for provider " + provider + ": " + upstreamModel);
        }
        return List.of(new Candidate(adapter, upstreamModel));
    }
}