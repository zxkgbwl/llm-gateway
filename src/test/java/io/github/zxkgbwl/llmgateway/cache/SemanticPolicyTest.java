package io.github.zxkgbwl.llmgateway.cache;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class SemanticPolicyTest {

    @Test
    void plainQuestionIsEligible() {
        assertTrue(SemanticPolicy.eligible("how do I return an item"));
        assertTrue(SemanticPolicy.eligible("怎么退货"));
    }

    @Test
    void digitsAndTimeWordsAreExcluded() {
        assertFalse(SemanticPolicy.eligible("refund within 30 days"));
        assertFalse(SemanticPolicy.eligible("weather in Beijing tomorrow"));
        assertFalse(SemanticPolicy.eligible("今天的最新消息"));
    }
}
