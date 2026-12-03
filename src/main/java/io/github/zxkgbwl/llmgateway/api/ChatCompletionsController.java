package io.github.zxkgbwl.llmgateway.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.zxkgbwl.llmgateway.cache.*;
import io.github.zxkgbwl.llmgateway.common.ChatRequest;
import io.github.zxkgbwl.llmgateway.common.RequestTrace;
import io.github.zxkgbwl.llmgateway.metrics.StreamMetrics;
import io.github.zxkgbwl.llmgateway.provider.*;
import io.github.zxkgbwl.llmgateway.quota.QuotaSettler;
import io.github.zxkgbwl.llmgateway.routing.CandidateResolver;
import io.github.zxkgbwl.llmgateway.routing.RequestProfile;
import io.github.zxkgbwl.llmgateway.routing.RoutingStrategy;
import io.github.zxkgbwl.llmgateway.tenant.Tenant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;
import java.util.function.Consumer;

@RestController
public class ChatCompletionsController {
    private static final Logger log = LoggerFactory.getLogger(ChatCompletionsController.class);

    private final FailoverClient client;
    private final CandidateResolver router;
    private final ObjectMapper json;
    private final QuotaSettler settler;
    private final double inputFactor;
    private final Duration firstTokenTimeout;
    private final StreamMetrics metrics;
    private final ResponseCache cache;
    static final String CACHE_HEADER = "x-gateway-cache";
    private final CacheSettler cacheSettler;
    private final RoutingStrategy strategy;

    public ChatCompletionsController(FailoverClient client, CandidateResolver router, ObjectMapper json,
                                     QuotaSettler settler,
                                     @Value("${gateway.quota.input-factor: 1.3}") double inputFactor,
                                     @Value("${gateway.timeouts.first-token-seconds:60}") long firstTokenSeconds,
                                     @Value("${gateway.failover.first-byte-budget-seconds:15}") long firstByteBudgetSeconds,
                                     StreamMetrics metrics,
                                     ResponseCache cache,
                                     CacheSettler cacheSettler,
                                     RoutingStrategy strategy) {
        // 首 token 超时必须比首字节总预算长：首字节前的失败要交给 FailoverClient 重试或切换
        if (firstTokenSeconds <= firstByteBudgetSeconds) {
            throw new IllegalStateException("gateway.timeouts.first-token-seconds (" + firstTokenSeconds
                    + ") must be greater than gateway.failover.first-byte-budget-seconds (" + firstByteBudgetSeconds + ")");
        }
        this.client = client;
        this.router = router;
        this.json = json;
        this.settler = settler;
        this.inputFactor = inputFactor;
        this.firstTokenTimeout = Duration.ofSeconds(firstTokenSeconds);
        this.metrics = metrics;
        this.cache = cache;
        this.cacheSettler = cacheSettler;
        this.strategy = strategy;
    }

    @PostMapping("/v1/chat/completions")
    public Mono<ResponseEntity<Flux<ServerSentEvent<String>>>> chat(
            @RequestBody ChatCompletionRequest request,
            @RequestHeader(value = CACHE_HEADER, required = false) String cacheDirective,
            ServerWebExchange exchange) {

        //本模型目前只支持stream，不支持多模态
        if (!Boolean.TRUE.equals(request.stream())) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Only stream=true is supported");
        }
        Tenant tenant = exchange.getRequiredAttribute(Tenant.ATTR);

        List<Candidate> candidateList = router.resolve(request.model());


        ChatRequest chatRequest = toChatRequest(request, tenant.defaultMaxTokens());
        int estimatedInput = QuotaSettler.estimateInput(chatRequest, inputFactor);

        // 客户端显式跳过缓存：不读也不写
        boolean bypass = "bypass".equalsIgnoreCase(cacheDirective);
        // 先查缓存再决定响应：命中与否要写进响应头
        return cache.lookup(tenant.id(), chatRequest, bypass)
                .map(l -> l.isHit()
                        ? respond(l.result(), replayBody(request, tenant, candidateList, l))
                        : respond(l.result(), upstreamBody(request, tenant, candidateList, chatRequest,
                        estimatedInput, l.store())));
    }

    // OpenAI 请求 → 内部统一请求;
    private static ChatRequest toChatRequest(ChatCompletionRequest request, int defaultMaxTokens) {
        int maxTokens = request.maxTokens() != null ? request.maxTokens() : defaultMaxTokens;
        List<ChatRequest.Message> messages = request.messages().stream()
                .map(m -> new ChatRequest.Message(ChatRequest.Role.valueOf(m.role().toUpperCase()), m.content())) // 如果内部的 role 是枚举，在这里做映射
                .toList();
        return new ChatRequest(request.model(), messages, maxTokens);
    }

    private Flux<ServerSentEvent<String>> upstreamBody(ChatCompletionRequest request, Tenant tenant,
                                                       List<Candidate> candidateList, ChatRequest chatRequest,
                                                       int estimatedInput, Consumer<CachedAnswer> store) {
        return Flux.defer(() -> {
            OpenAiChunkEncoder encoder = new OpenAiChunkEncoder(json, request.model(), request.includeUsage());
                    // 路由只决定尝试顺序；重试、切换、冷却仍在 FailoverClient 里
                    List<Candidate> ordered = strategy.order(
                            new RequestProfile(request.model(), estimatedInput, chatRequest.maxTokens()), candidateList);
            RequestTrace trace = RequestTrace.start();
            StreamMetrics.Recorder recorder = metrics.start(tenant.id(), request.model(), trace);
            Flux<StreamEvent> events = recorder.observe(settler.meter(tenant,
                    request.model(),
                    estimatedInput,
                    chatRequest.maxTokens(),
                    trace,
                    () -> FirstTokenTimeout.apply(
                            client.streamWithFailover(ordered, chatRequest, trace::onAttempt),
                            firstTokenTimeout)));
            events = new AnswerRecorder().record(events, store);
            return events.concatMapIterable(encoder::encode)
                    .map(data -> ServerSentEvent.<String>builder(data).build());

        })
                .doOnCancel(() -> log.info("客户端断开，取消上游请求：model={}", request.model()))
                .doFinally(signal -> log.info("流结束：model={}, signal={}", request.model(), signal));

    }

    /** 命中：不打上游、不扣 TPM、不进延迟指标；只留账（settlement 日志 + Kafka 事件） */
    private Flux<ServerSentEvent<String>> replayBody(ChatCompletionRequest request, Tenant tenant,
                                                     List<Candidate> candidateList, CacheLookup hit) {
        return Flux.defer(() -> {
            cacheSettler.onHit(tenant.id(), request.model(), candidateList, hit.answer(), hit.layer());
            OpenAiChunkEncoder encoder = new OpenAiChunkEncoder(json, request.model(), request.includeUsage());
            return AnswerRecorder.replay(hit.answer())
                    .concatMapIterable(encoder::encode)
                    .map(data -> ServerSentEvent.<String>builder(data).build());
        });
    }

    private static ResponseEntity<Flux<ServerSentEvent<String>>> respond(String cacheResult,
                                                                         Flux<ServerSentEvent<String>> body) {
        return ResponseEntity.ok()
                .header("X-Accel-Buffering", "no")
                .header(CACHE_HEADER, cacheResult)
                .body(body);
    }

 }
