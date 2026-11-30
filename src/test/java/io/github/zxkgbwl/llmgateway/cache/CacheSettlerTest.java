package io.github.zxkgbwl.llmgateway.cache;

import io.github.zxkgbwl.llmgateway.cost.PriceTable;
import io.github.zxkgbwl.llmgateway.events.SettlementEvent;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class CacheSettlerTest {

    @Test
    void hitEmitsCacheEventWithZeroCostAndNoReservation() {
        List<SettlementEvent> events = new ArrayList<>();
        CacheSettler settler = new CacheSettler(PriceTable.EMPTY, new SimpleMeterRegistry(), events::add);

        settler.onHit("demo", "flash", List.of(), new CachedAnswer("hi", 28, 71), "semantic");

        assertEquals(1, events.size());
        SettlementEvent e = events.get(0);
        assertEquals("CACHE", e.source());
        assertEquals("cache", e.provider());
        assertEquals("COMPLETE", e.outcome());
        assertEquals("semantic", e.cacheLayer());
        assertEquals(0, e.reserved());
        assertEquals(0L, e.costNanoUsd());
        assertTrue(e.costEstimated());
        assertEquals(28, e.inputTokens());
        assertEquals(71, e.outputTokens());
        assertNull(e.savedNanoUsd());   // 没有候选 / 价格，不猜
    }

    @Test
    void listenerFailureDoesNotPropagate() {
        CacheSettler settler = new CacheSettler(PriceTable.EMPTY, new SimpleMeterRegistry(),
                e -> { throw new IllegalStateException("kafka down"); });
        assertDoesNotThrow(() -> settler.onHit("demo", "flash", List.of(), new CachedAnswer("hi", 1, 1), "exact"));
    }
}