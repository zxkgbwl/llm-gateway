package io.github.zxkgbwl.llmgateway.provider;

import io.github.zxkgbwl.llmgateway.provider.ProviderProperties.ProviderConfig;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class ProviderRegistryTest {

    private static ProviderConfig cfg(String type) {
        return new ProviderConfig(type, "http://localhost:1", "key");
    }


    @Test
    void rejectsUnknownType() {
        var e = assertThrows(IllegalStateException.class,
                () -> ProviderRegistry.from(new ProviderProperties(Map.of("x", cfg("gemin")))));
        assertTrue(e.getMessage().contains("gateway.providers.x.type"));
    }


}