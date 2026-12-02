package io.github.zxkgbwl.llmgateway.api;

// import 按实际包路径调整

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.zxkgbwl.llmgateway.cache.*;
import io.github.zxkgbwl.llmgateway.cost.PriceTable;
import io.github.zxkgbwl.llmgateway.cost.PricingProperties;
import io.github.zxkgbwl.llmgateway.events.KafkaSettlementPublisher;
import io.github.zxkgbwl.llmgateway.events.SettlementListener;
import io.github.zxkgbwl.llmgateway.metrics.StreamMetrics;
import io.github.zxkgbwl.llmgateway.provider.*;
import io.github.zxkgbwl.llmgateway.quota.QuotaSettler;
import io.github.zxkgbwl.llmgateway.quota.RedisTpmLimiter;
import io.github.zxkgbwl.llmgateway.quota.TpmLimiter;
import io.github.zxkgbwl.llmgateway.routing.CandidateResolver;
import io.github.zxkgbwl.llmgateway.routing.LatencyTracker;
import io.github.zxkgbwl.llmgateway.routing.ModelAliasProperties;
import io.github.zxkgbwl.llmgateway.sse.SseDecoder;
import io.github.zxkgbwl.llmgateway.tenant.ApiKeyFilter;
import io.lettuce.core.ClientOptions;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.codec.ByteArrayCodec;
import io.lettuce.core.protocol.ProtocolVersion;
import io.micrometer.core.instrument.MeterRegistry;
import io.netty.channel.ChannelOption;
import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.netty.http.client.HttpClient;
import reactor.netty.resources.ConnectionProvider;
import io.github.zxkgbwl.llmgateway.tenant.TenantProperties;
import io.github.zxkgbwl.llmgateway.tenant.TenantRegistry;

import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * 组件装配：所有依赖在构造时注入。API Key 从环境变量读取。
 */
@Configuration
@EnableConfigurationProperties({TenantProperties.class, ModelAliasProperties.class, PricingProperties.class})
public class GatewayConfig {

    private static final Logger log = LoggerFactory.getLogger(GatewayConfig.class);

    @Bean
    public TenantRegistry tenantRegistry(TenantProperties tenantProperties) {
        return new TenantRegistry(tenantProperties.tenants());
    }

    @Bean
    public ApiKeyFilter apiKeyFilter(TenantRegistry registry) {
        return new ApiKeyFilter(registry);
    }

    @Bean
    public TpmLimiter tpmLimiter(ReactiveStringRedisTemplate redis) {
        return new RedisTpmLimiter(redis);
    }

    @Bean
    public PriceTable priceTable(PricingProperties props) {
        return new PriceTable(props.pricing() == null ? List.of() : props.pricing());
    }

    @Bean
    public NewTopic settlementTopic(@Value("${gateway.events.settlement-topic}") String topic) {
        // 启动时由 KafkaAdmin 自动创建；Kafka 不在时只记错误，不影响启动
        return TopicBuilder.name(topic).partitions(3).replicas(1).build();
    }

    @Bean
    public SettlementListener settlementListener(KafkaTemplate<String, String> kafka, ObjectMapper json,
                                                 @Value("${gateway.events.settlement-topic}") String topic) {
        return new KafkaSettlementPublisher(kafka, json, topic);
    }

    @Bean
    public QuotaSettler quotaSettler(TpmLimiter limiter, PriceTable prices, MeterRegistry registry,
                                     SettlementListener listener) {
        return new QuotaSettler(limiter, prices, registry, listener);
    }


    @Bean
    public StreamingClient streamingClient(WebClient.Builder builder,
                                           @Value("${gateway.timeouts.connect-ms:3000}") int connectMs,
                                           @Value("${gateway.timeouts.idle-seconds:30}") long idleSeconds) {
        // 每个流式请求会独占一条上游连接直到结束，连接池的大小决定了网关能同时承载多少个流
        ConnectionProvider pool = ConnectionProvider.builder("upstream")
                .maxConnections(2000)
                .pendingAcquireMaxCount(-1)
                .build();
        WebClient webClient = builder
                .clientConnector(new ReactorClientHttpConnector(HttpClient.create(pool)
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS,connectMs)))
                .build();
        return new StreamingClient(webClient, new SseDecoder(line -> {}), Duration.ofSeconds(idleSeconds));
    }

    @Bean
    public CooldownRegistry cooldownRegistry(
            @Value("${gateway.failover.default-cooldown-seconds:30}") long defaultCooldownSeconds) {
        return new CooldownRegistry(Clock.systemUTC(), Duration.ofSeconds(defaultCooldownSeconds));
    }

    @Bean
    public FailoverClient failoverClient(StreamingClient streamingClient, CooldownRegistry cooldowns,
                                         @Value("${gateway.failover.first-byte-budget-seconds:15}") long firstByteBudgetSeconds,
                                         @Value("${gateway.failover.per-attempt-seconds:5}") long perAttemptSeconds,
                                         MeterRegistry registry) {
        return new FailoverClient(streamingClient::stream, cooldowns,
                Duration.ofSeconds(firstByteBudgetSeconds), Clock.systemUTC(),
                Duration.ofSeconds(perAttemptSeconds), registry);
    }


    @Bean
    public CandidateResolver providerRouter(@Value("${GEMINI_API_KEY}") String geminiKey,
                                            @Value("${ANTHROPIC_API_KEY}") String anthropicKey,
                                            @Value("${gateway.ollama.base-url:http://localhost:11434/v1}") String ollamaUrl,
                                            ModelAliasProperties modelProperties,
                                            Environment env) {
        ProtocolAdapter gemini = new GeminiAdapter("https://generativelanguage.googleapis.com", geminiKey);
        ProtocolAdapter anthropic = new AnthropicAdapter("https://api.anthropic.com", anthropicKey);
        // Ollama 提供 OpenAI 兼容接口，直接复用 OpenAiAdapter；本地服务不校验 Key，随便填一个
        ProtocolAdapter ollama = new OpenAiAdapter("ollama", ollamaUrl, "ollama");

        Map<String, ProtocolAdapter> byPrefix = new HashMap<>();
        byPrefix.put("gemini-", gemini);
        byPrefix.put("claude-", anthropic);

        // 仅压测用：只有在 loadtest profile 下才注册假上游的路由，正常运行时 fake- 模型会返回 400
        if (env.acceptsProfiles(Profiles.of("loadtest"))) {
            byPrefix.put("fake-", new GeminiAdapter("http://localhost:8080", "fake-key"));
        }

        // 别名配置里的 provider 名字 → 厂商（第 4 步加 Ollama 时在这里加一项）
        Map<String, ProtocolAdapter> byProvider = List.of(gemini, anthropic, ollama).stream()
                .collect(Collectors.toMap(ProtocolAdapter::providerName, Function.identity()));

        return new CandidateResolver(byPrefix, byProvider, modelProperties.models());
    }

    @Bean
    public StreamMetrics streamMetrics(MeterRegistry registry, LatencyTracker latencyTracker) {
        return new StreamMetrics(registry, latencyTracker);
    }

    @Bean
    public ExactCache exactCache(ReactiveStringRedisTemplate redis, ObjectMapper json, MeterRegistry registry,
                                 @Value("${gateway.cache.ttl-seconds:3600}") long ttlSeconds) {
        return new ExactCache(redis, json, Duration.ofSeconds(ttlSeconds), registry);
    }

    @Bean
    public Embedder embedder(WebClient.Builder builder, @Value("${GEMINI_API_KEY}") String geminiKey,
                             @Value("${gateway.cache.semantic.embedding-model:gemini-embedding-001}") String model,
                             @Value("${gateway.cache.semantic.dimensions:768}") int dims) {
        return new GeminiEmbedder(builder, "https://generativelanguage.googleapis.com", geminiKey, model, dims);
    }

    /** 向量检索专用连接：RESP2（FT.SEARCH 返回格式固定），超时和 TPM 那边一样 500ms */
    @Bean(destroyMethod = "shutdown")
    public RedisClient vectorRedisClient(@Value("${spring.data.redis.host}") String host,
                                         @Value("${spring.data.redis.port}") int port) {
        RedisClient client = RedisClient.create(RedisURI.builder()
                .withHost(host).withPort(port).withTimeout(Duration.ofMillis(500)).build());
        client.setOptions(ClientOptions.builder().protocolVersion(ProtocolVersion.RESP2).build());
        return client;
    }

    @Bean
    public ResponseCache responseCache(ExactCache exact, Embedder embedder, RedisClient vectorRedisClient,
                                       MeterRegistry registry,
                                       @Value("${gateway.cache.semantic.enabled:true}") boolean enabled,
                                       @Value("${gateway.cache.semantic.dimensions:768}") int dims,
                                       @Value("${gateway.cache.semantic.threshold:0.95}") double threshold,
                                       @Value("${gateway.cache.semantic.timeout-ms:1500}") long timeoutMs,
                                       @Value("${gateway.cache.ttl-seconds:3600}") long ttlSeconds) {
        SemanticCache semantic = enabled
                ? connectSemantic(embedder, vectorRedisClient, registry, dims, threshold,
                Duration.ofSeconds(ttlSeconds), Duration.ofMillis(timeoutMs))
                : null;
        return new ResponseCache(exact, semantic, registry);
    }

    /** 连不上 Redis 或建不了索引：不启用语义缓存，只保留精确缓存，不影响启动 */
    private static SemanticCache connectSemantic(Embedder embedder, RedisClient client, MeterRegistry registry,
                                                 int dims, double threshold, Duration ttl, Duration timeout) {
        StatefulRedisConnection<byte[], byte[]> conn = null;
        try {
            conn = client.connect(ByteArrayCodec.INSTANCE);
            RedisVectorStore store = new RedisVectorStore(conn, dims);
            store.ensureIndex().block(Duration.ofSeconds(3));
            log.info("语义缓存已启用：dims={} threshold={}", dims, threshold);
            return new SemanticCache(embedder, store, threshold, ttl, timeout, registry);
        } catch (RuntimeException e) {
            if (conn != null) conn.close();
            log.warn("语义缓存未启用（只保留精确缓存）：{}", e.toString());
            return null;
        }
    }

    @Bean
    public CacheSettler cacheSettler(PriceTable prices, MeterRegistry registry, SettlementListener listener) {
        return new CacheSettler(prices, registry, listener);
    }



}