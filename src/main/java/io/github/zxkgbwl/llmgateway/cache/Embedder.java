package io.github.zxkgbwl.llmgateway.cache;

import reactor.core.publisher.Mono;

public interface Embedder {
    Mono<float[]> embed(String text);
}
