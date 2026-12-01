package io.github.zxkgbwl.llmgateway.routing;

import io.github.zxkgbwl.llmgateway.provider.Candidate;

import java.util.List;

public final class ConfigOrderStrategy implements RoutingStrategy{
    @Override
    public List<Candidate> order(RequestProfile context, List<Candidate> candidates) {
        return candidates;
    }
}
