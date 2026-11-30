package io.github.zxkgbwl.llmgateway.cache;

import com.fasterxml.jackson.databind.JsonNode;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;

public final class GeminiEmbedder implements Embedder{
    private final WebClient webClient;
    private final String model;
    private final int dims;

    public GeminiEmbedder(WebClient.Builder builder, String baseUrl, String apiKey, String model,  int dims) {
        this.webClient = builder.baseUrl(baseUrl).defaultHeader("x-goog-api-key", apiKey).build();
        this.model = model;
        this.dims = dims;
    }

    @Override
    public Mono<float[]> embed(String text) {
        Map<String, Object> body = Map.of(
                "content", Map.of("parts", List.of(Map.of("text", text))),
                "taskType", "SEMANTIC_SIMILARITY",
                "outputDimensionality", dims);


        return webClient.post().uri("/v1beta/models/{model}:embedContent", model)
                .bodyValue(body)
                .retrieve()
                .bodyToMono(JsonNode.class)
                .map(this::toUnitVector);
    }

    private float[] toUnitVector(JsonNode resp) {
        JsonNode values = resp.path("embedding").path("values");
        if (values.size() != dims) {
            throw new IllegalArgumentException(String.format("Expected %d values, found %d", dims, values.size()));
        }

        float [] v = new float[dims];
        double sumSq = 0;
        for (int i = 0; i < dims; i++) {
            v[i] =(float) values.get(i).asDouble();
            sumSq += v[i]*v[i];
        }
        double norm = Math.sqrt(sumSq);
        if (norm > 0) {
            for (int i = 0; i < dims; i++) {
                v[i] /=(float)norm;
            }
        }
        return v;
    }

}
