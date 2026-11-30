package io.github.zxkgbwl.llmgateway.cache;

import io.github.zxkgbwl.llmgateway.common.ChatRequest;
import io.github.zxkgbwl.llmgateway.provider.FinishReason;
import io.github.zxkgbwl.llmgateway.provider.StreamEvent;
import io.github.zxkgbwl.llmgateway.provider.StreamEvent.*;
import io.github.zxkgbwl.llmgateway.provider.Usage;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class AnswerRecorderTest {

    @Test
    void stopAnswerIsCachedAndReplaysTheSame() {
        List<CachedAnswer> stored = new ArrayList<>();
        Flux<StreamEvent> upstream = Flux.just(new TextDelta("Hel"), new TextDelta("lo"),
                new UsageUpdate(new Usage(10, 2)), new Finished(FinishReason.STOP, "stop"));

        StepVerifier.create(new AnswerRecorder().record(upstream, stored::add))
                .expectNextCount(4).verifyComplete();
        assertEquals(List.of(new CachedAnswer("Hello", 10, 2)), stored);

        StepVerifier.create(AnswerRecorder.replay(stored.get(0)))
                .expectNext(new TextDelta("Hello"))
                .expectNext(new UsageUpdate(new Usage(10, 2)))
                .expectNextMatches(e -> e instanceof Finished f && f.reason() == FinishReason.STOP)
                .verifyComplete();
    }

    @Test
    void truncatedAnswerIsNotCached() {
        List<CachedAnswer> stored = new ArrayList<>();
        Flux<StreamEvent> upstream = Flux.just(new TextDelta("half"), new Finished(FinishReason.LENGTH, "MAX_TOKENS"));

        StepVerifier.create(new AnswerRecorder().record(upstream, stored::add))
                .expectNextCount(2).verifyComplete();
        assertTrue(stored.isEmpty());
    }

    @Test
    void keyIsolatesTenants() {
        ChatRequest req = ChatRequest.ofPrompt("flash", "hi", 1024);
        assertNotEquals(CacheKeys.exact("a", req), CacheKeys.exact("b", req));
        assertEquals(CacheKeys.exact("a", req), CacheKeys.exact("a", req));
    }
}