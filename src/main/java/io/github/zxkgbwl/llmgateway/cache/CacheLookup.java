package io.github.zxkgbwl.llmgateway.cache;

import java.util.function.Consumer;

/**
 * 查缓存的结果。result 写进响应头 x-gateway-cache：hit-exact / hit-semantic / miss / bypass。
 * 命中时 answer 非空；未命中时 store 负责把上游的回答写回缓存。
 */
public record CacheLookup(String result, CachedAnswer answer, Consumer<CachedAnswer> store) {
    private static final Consumer<CachedAnswer> NO_STORE = (a) -> {};

    static CacheLookup hit(String result, CachedAnswer answer) {
        return new CacheLookup(result, answer, NO_STORE);
    }

    static CacheLookup miss(Consumer<CachedAnswer> store) {
        return new CacheLookup("miss", null, store);
    }

    static CacheLookup bypass() {
        return new CacheLookup("bypass", null, NO_STORE);
    }

    public boolean isHit() {
        return answer != null;
    }

    /** exact / semantic；未命中为 null */
    public String layer() {
        return isHit() ? result.substring("hit-".length()) : null;
    }
}
