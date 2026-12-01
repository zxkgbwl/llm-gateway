package io.github.zxkgbwl.llmgateway.routing;

import io.github.zxkgbwl.llmgateway.provider.Candidate;
import io.github.zxkgbwl.llmgateway.provider.ProtocolAdapter;
import org.junit.jupiter.api.Test;


import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static reactor.core.publisher.Mono.when;

class LowestLatencyStrategyTest {

    private static Candidate cand(String provider, String model) {
        ProtocolAdapter adapter = mock(ProtocolAdapter.class);
        when(adapter.providerName()).thenReturn(provider);
        return new Candidate(adapter, model);
    }

    private static final RequestProfile PROFILE = new RequestProfile("flash", 100, 1024);

    @Test
    void orderByTTFTandFallbackTheLast() {
        Candidate gemini = cand("gemini", "flash");
        Candidate claude = cand("anthropic", "haiku");
        Candidate ollama = cand("ollama", "qwen");
        LatencyTracker tracker = new LatencyTracker();
        tracker.record(gemini.key(), 800_000_000L);  // 800ms
        tracker.record(claude.key(), 300_000_000L);  // 300ms
        tracker.record(ollama.key(), 10_000_000L);   // 10ms，最快，但是降级层
        LowestLatencyStrategy strategy = new LowestLatencyStrategy(Set.of("ollama"), tracker);

        assertEquals(List.of(claude, gemini, ollama), strategy.order(PROFILE, List.of(gemini, claude, ollama)));
    }

    @Test
    void candidateWillBeTriedOnceWhenNoExample() {
        Candidate gemini = cand("gemini", "flash");
        Candidate claude = cand("anthropic", "haiku"); // 没有样本，乐观按 0 处理
        LatencyTracker tracker = new LatencyTracker();
        tracker.record(gemini.key(), 500_000_000L);
        LowestLatencyStrategy strategy = new LowestLatencyStrategy(Set.of(), tracker);

        assertEquals(List.of(claude, gemini), strategy.order(PROFILE, List.of(gemini, claude)));
    }
}