package io.github.zxkgbwl.llmgateway.routing;

import io.github.zxkgbwl.llmgateway.cost.PriceTable;
import io.github.zxkgbwl.llmgateway.cost.PricingProperties;
import io.github.zxkgbwl.llmgateway.provider.Candidate;
import io.github.zxkgbwl.llmgateway.provider.ProtocolAdapter;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;


class CheapestFirstStrategyTest {

    private static Candidate cand(String provider, String model) {
        ProtocolAdapter adapter = mock(ProtocolAdapter.class);
        when(adapter.providerName()).thenReturn(provider);
        return new Candidate(adapter, model);
    }

    private static PricingProperties.ModelPrice price(String provider, String model, String in, String out) {
        return new PricingProperties.ModelPrice(provider, model, new BigDecimal(in), new BigDecimal(out), null);
    }

    @Test
    void orderOfCandidatesChangedByPrices() {
        Candidate a = cand("a", "m"); // 输入便宜、输出贵
        Candidate b = cand("b", "m"); // 输入贵、输出便宜
        PriceTable prices = new PriceTable(List.of(
                price("a", "m", "0.1", "10"), price("b", "m", "1", "2")));
        CheapestFirstStrategy strategy = new CheapestFirstStrategy(prices, Set.of());

        // 输出为主：b 更便宜
        assertEquals(List.of(b, a), strategy.order(new RequestProfile("x", 100, 8000), List.of(a, b)));
        // 输入为主：a 更便宜
        assertEquals(List.of(a, b), strategy.order(new RequestProfile("x", 100_000, 100), List.of(a, b)));
    }

    @Test
    void fallbacksInTheLast() {
        Candidate gemini = cand("gemini", "flash");
        Candidate claude = cand("anthropic", "haiku");
        Candidate ollama = cand("ollama", "qwen"); // 价格 0，成本最低，但角色是兜底
        PriceTable prices = new PriceTable(List.of(
                price("gemini", "flash", "0.1", "0.4"),
                price("anthropic", "haiku", "1", "5"),
                price("ollama", "qwen", "0", "0")));
        CheapestFirstStrategy strategy = new CheapestFirstStrategy(prices, Set.of("ollama"));

        // 入参故意把 ollama 放第一、claude 放第二
        assertEquals(List.of(gemini, claude, ollama),
                strategy.order(new RequestProfile("flash", 100, 1024), List.of(ollama, claude, gemini)));
    }
}