# 第 7 周：按成本和延迟路由

## 做了什么
1. 503 / 529 过载直接切换，不再原地重试
2. 路由策略：成本最低优先、上游 TTFT 最低优先，默认仍是配置顺序
3. 推理感知路由只留扩展点（`LoadSource`），不接入任何策略

## 请求流程
```
router.route(model) 展开别名（配置顺序）
  → strategy.order(profile, candidates) 重排
  → FailoverClient 按新顺序尝试（重试 / 切换 / 冷却逻辑不变）
  → 流正常结束 → StreamMetrics 记指标，同时把上游 TTFT 喂给 LatencyTracker
```
缓存命中不排序，也不进延迟指标；节省金额口径（别名第一候选价格）不变。

## 设计决定与理由

**1. 路由只重排候选，故障切换仍归 FailoverClient**
策略只回答“先试谁”，失败后怎么办仍由 FailoverClient 决定。预扣和结算因此依然只发生一次，两个模块职责不重叠。

**2. 成本按最坏情况排序**
估算 = 输入估算（预扣同一口径）+ max_tokens 作为输出上界。输入价和输出价不同，同一别名下最便宜的候选会随请求大小变化（输入很长偏向输入价低的，输出很长偏向输出价低的），所以排序必须知道请求体量，这就是 `RequestProfile` 存在的原因。
改进方向：用历史输出 P50 代替 max_tokens 估算。

**3. 降级层是角色，不是价格的属性（验证时真实踩到的问题）**
最初用“没配价格的候选排最后”来识别 Ollama。实际 Ollama 配了价格 0，`cheapest` 把它排第一，白白重试了两次 ConnectException。
修法：`gateway.routing.fallback-providers` 显式声明降级层，两个策略都先把降级层分出来，只在其余候选里排序，降级层固定排最后。
已知局限：按厂商声明；如果同一厂商里既有主力又有兜底的模型，要改成按候选标记。

**4. 延迟只用上游 TTFT（EWMA），不用客户端 TTFT**
客户端 TTFT 含重试和切换，会把别的候选的失败算到当前候选头上。上游 TTFT 从实际服务的那次尝试开始起算。
样本只来自正常完成的流；没有样本的候选按 0 处理（乐观），所以会先被试一次。
已知局限：没被选中的候选没有新样本，慢过一次就可能长期被排后（缺少探索）；长 prompt 会抬高均值；每实例内存，不共享。

**5. 503 / 529 直接切换，不记冷却**
`ErrorClass` 新增 `OVERLOADED`：过载时原地重试只会加重上游压力，所以直接切换。
不记冷却：冷却的语义是“被限流”，全部冷却会返回 429（`upstream_rate_limit`）；过载应该落到 503（`upstream_unavailable`）。
其余 5xx（500 / 502 / 504）和 408 仍是 `RETRYABLE`，同一候选重试 1 次再切换。
改进方向：过载的短冷却加探测。

**6. 推理感知路由只留扩展点**
`LoadSource` 返回候选的队列深度和 KV cache 占用，默认返回空，目前没有策略使用。托管 API（Gemini / Claude）不暴露内部负载，这个信号只有自建推理服务（vLLM 等）才有，所以留到 vLLM 阶段。接入时新增一个策略，通过构造函数注入 `LoadSource`，`RoutingStrategy` 的签名不用改。

## 概念：prefill 与 decode
- **prefill**：一次性读完整段 prompt，可并行，算力瓶颈。TTFT ≈ 排队 + prefill，prompt 越长越慢。
- **decode**：逐 token 生成，每个 token 依赖前一个，不能并行；每步都要把模型权重从显存读一遍，显存带宽瓶颈。TPOT ≈ decode 速度。
- 第 5 周的 TTFT 和 TPOT 指标恰好对应这两个阶段。
- 推理感知路由要关心的就是：长 prompt 的 prefill 会占住算力拖慢别人的 TTFT，decode 并发多了大家的 tok/s 都会下降，所以要看对方的队列和显存占用。
- KV cache 留到 vLLM 阶段。

## 配置
```yaml
gateway:
  routing:
    strategy: cheapest          # config / cheapest / latency，配错启动即失败
    fallback-providers: ollama  # 降级层厂商，多个用逗号分隔
```

## 验证
- 503 过载：日志里 `class=OVERLOADED` 后只有 `try=1` 就切到下一个候选，结算正常。
- 现有 503 用例改为“直接切换，不重试”；新增 500 用例覆盖“重试 1 次再切换”。
- 新增 `CheapestFirstStrategyTest`、`LowestLatencyStrategyTest`；全部测试通过。
- 修 `fallback-providers` 后，`cheapest` 下第一个候选不再是 ollama。

## 已知差距 / 后续
- `ProviderRouter` 职责属于 routing，却在 `api` 包，第 8 周归位到 `routing`。
- 延迟路由缺少探索；多实例间不共享延迟数据。
- 过载的短冷却加探测。
- 路由策略目前是全局配置，没有按别名或租户区分。

## 面试素材
- 为什么路由只重排、不处理失败：职责分离，预扣和结算只发生一次。
- 成本排序为什么要看请求大小：输入价和输出价不同，最便宜的候选随请求变化。
- 降级层为什么不能靠价格识别：价格 0 的本地模型会被 cheapest 当成首选，这是验证时真实踩到的问题。
- 延迟路由为什么用上游 TTFT：避免把重试和切换的耗时算到当前候选头上；局限是缺少探索。
- 503 和 429 为什么区别对待：限流是你超额了，要冷却；过载是对方扛不住，直接换，不要原地加压。
- 推理感知路由为什么现在只留接口：托管 API 看不到内部负载，需要自建推理服务才有这个信号。