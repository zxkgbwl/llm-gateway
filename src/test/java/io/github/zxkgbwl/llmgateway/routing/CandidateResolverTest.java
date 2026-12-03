package io.github.zxkgbwl.llmgateway.routing;

import io.github.zxkgbwl.llmgateway.common.InvalidRequestException;
import io.github.zxkgbwl.llmgateway.cost.PriceTable;
import io.github.zxkgbwl.llmgateway.cost.PricingProperties;
import io.github.zxkgbwl.llmgateway.provider.Candidate;
import io.github.zxkgbwl.llmgateway.provider.ProtocolAdapter;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.List;
import java.util.Map;


import static org.mockito.Mockito.mock;


class CandidateResolverTest {

    private static PriceTable prices(String... keys) {
        // ModelPrice 的字段顺序按 provider, model, inputPerMtok, outputPerMtok, cacheReadPerMtok 假设
        return new PriceTable(Arrays.stream(keys).map(k -> {
            String[] pm = k.split(":", 2);
            return new PricingProperties.ModelPrice(pm[0], pm[1],
                    BigDecimal.ONE, BigDecimal.ONE, null);
        }).toList());
    }

    private final ProtocolAdapter gemini = mock(ProtocolAdapter.class);
    private final ProtocolAdapter ollama = mock(ProtocolAdapter.class);
    private final CandidateResolver resolver = new CandidateResolver(
            Map.of("gemini", gemini, "ollama", ollama),
            Map.of("flash", List.of(
                    new MapAliasModels.ProviderModel("gemini", "gemini-3.1-flash-lite"),
                    new MapAliasModels.ProviderModel("ollama", "qwen2.5:0.5b"))),
            prices("gemini:gemini-3.1-flash-lite", "ollama:hf.co/a/b"));

    @Test
    void 别名展开成有序候选链() {
        List<Candidate> chain = resolver.resolve("flash");
        assertThat(chain).extracting(Candidate::model)
                .containsExactly("gemini-3.1-flash-lite", "qwen2.5:0.5b");
    }

    @Test
    void 显式厂商只有一个候选且剥掉厂商前缀() {
        List<Candidate> chain = resolver.resolve("gemini/gemini-3.1-flash-lite");
        assertThat(chain).hasSize(1);
        assertThat(chain.get(0).adapter()).isSameAs(gemini);
        assertThat(chain.get(0).model()).isEqualTo("gemini-3.1-flash-lite");
    }

    @Test
    void 只按第一个斜杠切分() {
        assertThat(resolver.resolve("ollama/hf.co/a/b").get(0).model()).isEqualTo("hf.co/a/b");
    }

    @Test
    void 裸模型名被拒绝() {
        assertThatThrownBy(() -> resolver.resolve("gemini-3.1-flash-lite"))
                .isInstanceOf(InvalidRequestException.class);
    }

    @Test
    void 未知厂商被拒绝() {
        assertThatThrownBy(() -> resolver.resolve("openai/gpt-x"))
                .isInstanceOf(InvalidRequestException.class);
    }

    @Test
    void 未配价格的显式模型被拒绝() {
        assertThatThrownBy(() -> resolver.resolve("gemini/gemini-9-ultra"))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("Unknown model");
    }

    @Test
    void 别名候选不受价格白名单限制() {
        assertThat(resolver.resolve("flash")).hasSize(2);
    }
}