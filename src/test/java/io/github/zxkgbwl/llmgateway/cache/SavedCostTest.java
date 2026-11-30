package io.github.zxkgbwl.llmgateway.cache;

import io.github.zxkgbwl.llmgateway.cost.PriceTable;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SavedCostTest {

    @Test
    void savedCostUsesInputAndOutputPrice() {
        // 输入 1 美元/百万，输出 5 美元/百万
        PriceTable.Price p = new PriceTable.Price(new BigDecimal("1"), new BigDecimal("5"), null);
        CachedAnswer a = new CachedAnswer("x", 28, 71);
        // 28×1 + 71×5 = 383 微美元 = 383000 纳美元（和你结算日志里 haiku 那一行 costNanoUsd=383000 一致）
        assertEquals(383_000L, p.costNanoUsd(a.inputTokens(), a.outputTokens(), 0));
    }
}