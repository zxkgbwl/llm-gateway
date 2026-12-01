package io.github.zxkgbwl.llmgateway.routing;

import io.github.zxkgbwl.llmgateway.provider.Candidate;

import java.util.List;

/**
 * 候选排序策略：输入别名展开后的候选，返回尝试顺序。
 *
 * <p>只重排，不过滤、不新增：冷却过滤和故障切换仍由 FailoverClient 负责。
 * 实现必须无状态或线程安全，且不能修改入参列表。
 */
public interface RoutingStrategy {
    List<Candidate> order(RequestProfile context, List<Candidate> candidates);
}