package io.github.zxkgbwl.llmgateway.routing;

import io.github.zxkgbwl.llmgateway.cost.PriceTable;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.beans.factory.annotation.Value;

import java.util.List;
import java.util.Set;

@Configuration
public class RoutingConfig {

    @Bean
    LatencyTracker latencyTracker() {
        return new LatencyTracker();
    }

    @Bean
    RoutingStrategy routingStrategy(@Value("${gateway.routing.strategy:config}") String name,
                                    @Value("${gateway.routing.fallback-providers:}") List<String> fallbackProviders,
                                    PriceTable prices, LatencyTracker latency) {
        Set<String> fallbacks = Set.copyOf(fallbackProviders);
        return switch (name) {
            case "config" -> new ConfigOrderStrategy();
            case "cheapest" -> new CheapestFirstStrategy(prices, fallbacks);
            case "latency" -> new LowestLatencyStrategy(fallbacks, latency);
            default -> throw new IllegalStateException(
                    "gateway.routing.strategy must be config / cheapest / latency, got: " + name);
        };
    }
}
