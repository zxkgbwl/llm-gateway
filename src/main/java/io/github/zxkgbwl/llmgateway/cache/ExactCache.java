package io.github.zxkgbwl.llmgateway.cache;


import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cache.Cache;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import reactor.core.publisher.Mono;

import java.time.Duration;

/**
 * 精确缓存，值为 CachedAnswer 的 JSON，带 TTL。
 *
 * <p>读失败 → 当作未命中，走上游（fail-open，和 TPM 预扣一致；最坏多等 500ms 的 Redis 超时）。
 * 写是 fire-and-forget：不能让写缓存拖慢流的结束，写失败只记日志。
 */

public class ExactCache {
    private static final Logger log = LoggerFactory.getLogger(ExactCache.class);

    private static final String PREFIX = "cache:exact:";

    private final ReactiveStringRedisTemplate redisTemplate;
    private final ObjectMapper jsonMapper;
    private final Duration ttl;
    private final Counter hit;
    private final Counter miss;
    private final Counter error;

    public ExactCache(ReactiveStringRedisTemplate redisTemplate, ObjectMapper jsonMapper, Duration ttl,
                      MeterRegistry meterRegistry) {
        this.redisTemplate = redisTemplate;
        this.jsonMapper = jsonMapper;
        this.ttl = ttl;
        // 提前注册为 0：懒创建会让 increase() 少算第一次
        this.hit = meterRegistry.counter("gateway.cache.lookups", "layer", "exact", "result", "hit" );
        this.miss = meterRegistry.counter("gateway.cache.lookups", "layer", "exact", "result", "miss");
        this.error = meterRegistry.counter("gateway.cache.lookups", "layer", "exact", "result", "error");

    }

    public Mono<CachedAnswer> get (String key) {
        return redisTemplate.opsForValue().get(PREFIX + key)
                .map(this::decode)
                .doOnNext(a->hit.increment())
                .switchIfEmpty(Mono.<CachedAnswer> fromRunnable(miss::increment))
                .onErrorResume(e ->{
                    error.increment();
                    log.warn("精确缓存读取失败，当作未命中：{}", e.toString());
                    return Mono.empty();
                });
    }

    public void put(String key, CachedAnswer answer) {
        String value;
        try {
            value = jsonMapper.writeValueAsString(answer);
        }catch (JsonProcessingException e) {
            log.warn("缓存序列化失败", e);
            return;
        }

        redisTemplate.opsForValue()
                        .set(PREFIX + key, value, ttl)
                        .subscribe(ok -> {}, e-> log.warn("精确缓存写入失败：{}", e.toString()));
    }

    private CachedAnswer decode(String value) {
        try {
            return jsonMapper.readValue(value, CachedAnswer.class);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("缓存内容无法解析", e);  // 由 onErrorResume 兜成未命中
        }
    }

}
