# llm-gateway

An LLM gateway in Java: one OpenAI-compatible streaming endpoint in front of Gemini, Claude and a local Ollama model, with token-based rate limiting, failover, cost attribution, two-layer caching and latency-aware routing.

Built on Spring WebFlux (Reactor Netty), Redis and Kafka. Tested with 2000 concurrent SSE streams on a single machine (see [Load test](#load-test)).

> Code comments and log messages are in Chinese. Everything else (README, commit messages) is in English.

## Features

- **OpenAI-compatible endpoint**: `POST /v1/chat/completions` with `stream: true` (non-streaming requests are rejected). Upstream providers are translated into four provider-neutral events and re-encoded as OpenAI chunks.
- **Multi-tenant keys**: virtual API keys (only the SHA-256 is stored), one tenant per key.
- **Token-per-minute limits**: reserve before the call, settle against real usage afterwards.
- **Failover**: error classification, one retry then switch, 429 cooldowns, immediate switch on 503/529 overload, layered timeouts.
- **Routing**: model aliases with ordered candidates, optionally ordered by cost or by observed latency.
- **Caching**: exact cache, then a semantic cache on a Redis vector index.
- **Observability**: TTFT, TPOT, tokens/s, per-tenant cost (Prometheus + Grafana), settlement events on Kafka.

## How a request flows

```
client ──► ApiKeyFilter                      virtual key -> tenant
           │
           ▼
      ChatCompletionsController
           │
           ▼
      ResponseCache ──hit──► replay cached answer (no quota, settled as source=CACHE)
       exact, then semantic
           │ miss
           ▼
      QuotaSettler.meter                     reserve tokens once, settle once
           │
           ▼
      RoutingStrategy.order                  config | cheapest | latency
           │
           ▼
      FailoverClient                         retry / switch / cooldown
           │
           ▼
      StreamingClient + ProtocolAdapter      Gemini, Anthropic, OpenAI-compatible (Ollama)
           │
           ▼
      StreamEvent (TextDelta, UsageUpdate, Finished, StreamError)
           │
           ▼
      OpenAiChunkEncoder ──► SSE to the client
```

## Quick start

Requirements: Java 21, Maven, Docker.

```powershell
docker compose up -d                       # Redis, Kafka, Prometheus, Grafana
$env:GEMINI_API_KEY    = "..."
$env:ANTHROPIC_API_KEY = "..."
```

Run `GatewayApplication` (from your IDE, or with Maven if you have the Spring Boot plugin configured). Optionally start Ollama on `localhost:11434` for the fallback tier.

A sample tenant (`vk-demo-123`, 10,000 TPM) is defined in `application.yml`. Send a request:

```powershell
'{"model":"flash","stream":true,"messages":[{"role":"user","content":"Say hi"}]}' | Set-Content body.json -Encoding ascii
curl.exe -N http://localhost:8080/v1/chat/completions `
  -H "Authorization: Bearer vk-demo-123" -H "Content-Type: application/json" `
  --data-binary "@body.json"
```

Useful response headers: `x-gateway-cache` (`hit-exact`, `hit-semantic`, `miss`, `bypass`), `x-ratelimit-remaining-tokens` and `Retry-After` on gateway 429s.

### Configuration (excerpt)

```yaml
gateway:
  models:                          # alias -> ordered candidates
    flash:
      - { provider: gemini,    model: gemini-3.1-flash-lite }
      - { provider: anthropic, model: claude-haiku-5-5 }
      - { provider: ollama,    model: "qwen2.5:0.5b" }   # fallback tier
  routing:
    strategy: config               # config | cheapest | latency
    fallback-providers: ollama     # always tried last
  cache:
    semantic:
      enabled: true
      threshold: 0.96
```

## Design decisions and trade-offs

**Two kinds of errors, split at the first upstream byte.** Before the first byte the client has seen nothing, so an upstream failure can still become a proper HTTP status and be retried or routed elsewhere. After the first byte the client already has a 200, so the gateway emits an in-stream error event and no `[DONE]`. The retry boundary is the upstream's first byte, which is more conservative than the client's first byte (a known gap).

**Rate limit on tokens, not requests: reserve, then settle.** The output length is unknown up front. The gateway reserves `estimated input (jtokkit, x1.3) + max_tokens` in a Redis Lua token bucket (time from Redis `TIME`), then settles against the provider's real usage, allowing the bucket to go into debt. Settlement happens exactly once whether the stream completes, fails or is cancelled. If Redis is down the limiter fails open and the real usage is charged at settlement. A possible improvement is reserving by the historical P95 of output length.

**Failover is classified, not blanket.** Errors are mapped to classes: retryable, rate limited, provider misconfigured, overloaded, client error, internal. Retryable errors retry once on the same candidate and then switch; 429 records a cooldown and switches; 503/529 switch immediately without a cooldown (a cooldown means "rate limited", and all-cooled-down returns 429 while overload should surface as 503); client errors are returned as they are. Retries and switches sit inside the metering, so a request is reserved and settled once no matter how many candidates were tried. Timeouts are layered: connect, a shared first-byte budget, a per-attempt cap, first token and idle.

**Embeddings measure relatedness, a cache needs equivalence.** The semantic cache stores single-turn requests only, filters by tenant, model and a hash of the system prompt before a KNN search, and skips questions containing digits or time words. The 0.96 threshold comes from 22 labelled pairs whose similarity ranges overlap (the lowest equivalent pair scored 0.889, the highest different pair 0.964), so no threshold is clean. An exact cache sits in front of it. Cache hits are not charged against the tenant's TPM; they are recorded as `source=CACHE` with an estimate of the saved cost.

**Routing only reorders candidates.** `RoutingStrategy.order(RequestProfile, candidates)` returns an order and `FailoverClient` still owns switching. The cost strategy estimates `input + max_tokens` priced per candidate, so the cheapest candidate depends on request size. The latency strategy uses an EWMA of upstream time to first token. The fallback tier is a role declared by provider name, not a property of price: the local model is priced at 0 and a "cheapest first" rule put it first until the tier was made explicit. A `LoadSource` interface is the extension point for inference-aware routing (queue depth, KV-cache pressure), which hosted APIs do not expose.

**Observability follows the money.** Each settlement produces a log line and a Kafka event keyed by tenant. Latency metrics are TTFT (client view), upstream TTFT, TPOT and tokens per second, recorded only for streams that finished normally. Cost is computed in integer nano-USD and flagged when it is estimated.

**Concurrency: a stream costs memory, not a thread.** See the load test below.

## Load test

A `loadtest` Spring profile enables a fake Gemini upstream (300 chunks, one every 100 ms, about 30 s per stream), a tenant with a very large TPM and disables the semantic cache. The k6 script `loadtest/stream.js` holds the target number of concurrent streams for 90 seconds.

```powershell
# run the gateway with --spring.profiles.active=loadtest and -Xmx512m, then:
k6 run -e TARGET=1000 loadtest/stream.js
```

Results on one 8-core machine (k6, gateway, fake upstream and Docker all on the same box):

| Concurrent streams | Failed requests | TTFT p50 | TTFT p95 |
|---|---|---|---|
| 500 | 0 | 122 ms | 145 ms |
| 1000 | 0 | 123 ms | 163 ms |
| 2000 (warm JVM) | 0 | 129 ms | 234 ms |
| 2000 (cold JVM) | 0 | 130 ms | 670 ms |

- The fake upstream waits 100 ms for the first token, so the gateway adds roughly 25 ms.
- Heap peaked at about 187 MB, 282 MB and 485 MB (500, 1000, 2000) with `-Xmx512m`. That is roughly 100-150 KB per live stream (a rough estimate), so the 2000-stream run sits close to that heap limit.
- Eight `reactor-http-nio` threads carried all streams. The total thread count grew from 38 (500) to about 110 (1000) and stayed there at 2000; the growth is the `boundedElastic` scheduler (used for Kafka sends) reaching its cap of 80 (8 cores x 10). Why it needs that many threads is not established.
- GC was G1 young collections only: about 1.4% to 2.8% of time, longest single pause about 50 ms, no full GC.
- A freshly started JVM has about three times the p95 of a warm one. In production, warm up an instance before sending it traffic.
- A first 2000-stream run showed 0.4% failures. The cause was in the fake upstream (a `Flux.interval` without backpressure), not in the gateway; the gateway retried those failures as designed. The 500-stream run had one stream without `[DONE]`, which did not reproduce.

## Known limitations

- Streaming only; no non-streaming or tool-calling support.
- Cooldowns and latency statistics live in each instance's memory and are not shared across instances.
- Kafka settlement events can be lost if the process dies while they sit in the producer buffer (strict delivery would need an outbox); the settlement log line is the fallback.
- Semantic cache: negations, antonyms and same-type entities are separated only by the threshold. Raw question text is stored until the TTL expires.
- The latency strategy has no exploration: a candidate that is never chosen never gets new samples.
- The fallback tier is declared per provider; a provider that is both a main and a fallback candidate would need a per-candidate flag.
- No `cache_control` is sent to Anthropic, so cache reads are always zero and cache writes are priced as normal input.
- Tenant is a metric label, which is high-cardinality with many tenants.
- Load test numbers come from a single machine with the fake upstream inside the gateway JVM.

## Project layout

Package `io.github.zxkgbwl.llmgateway`:

| Package | Purpose |
|---|---|
| `api` | request DTOs, controller, error handler, OpenAI chunk encoder, wiring |
| `sse` | SSE framing |
| `provider` | transport, adapters, event translation, failover, error classes, cooldowns |
| `routing` | candidate resolution, ordering strategies, latency tracker |
| `quota`, `tenant` | TPM limiter, settlement, tenants and keys |
| `cache` | exact and semantic caches, cache settlement |
| `cost`, `metrics`, `events` | prices, latency and cost metrics, Kafka settlement events |
| `playground` | fake upstream for load testing and experiments |

### Adding a provider

1. Implement `ProtocolAdapter` (`buildRequest` and a per-stream event translator).
2. Capture a real stream with `curl.exe -N` and add a translator test under `src/test/.../provider`.
3. Register the adapter in `GatewayConfig` and, if needed, add pricing under `gateway.pricing`.

## Development

```powershell
mvn test
```

`SemanticCacheTest` starts Redis 8 with Testcontainers, so Docker must be running. Dashboards are provisioned from `monitoring/`.
