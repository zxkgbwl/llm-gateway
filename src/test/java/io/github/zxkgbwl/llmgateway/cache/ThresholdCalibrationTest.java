package io.github.zxkgbwl.llmgateway.cache;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.web.reactive.function.client.WebClient;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 阈值校准实验：不是断言测试，只打印相似度分布。
 * 运行：mvn test -Dtest=ThresholdCalibrationTest -Dcalibrate=true
 * （IDEA 里在 VM options 加 -Dcalibrate=true，并确保环境变量 GEMINI_API_KEY 可见）
 * 免费层 embedding 限 100 次/分钟、1000 次/天，所以每次调用间隔 700ms，句子去重。
 */
@EnabledIfSystemProperty(named = "calibrate", matches = "true")
@EnabledIfEnvironmentVariable(named = "GEMINI_API_KEY", matches = ".+")
class ThresholdCalibrationTest {

    record Row(String label, String a, String b, double sim) {}

    @Test
    void printSimilarityDistribution() throws Exception {
        Embedder embedder = new GeminiEmbedder(WebClient.builder(),
                "https://generativelanguage.googleapis.com", System.getenv("GEMINI_API_KEY"),
                "gemini-embedding-001", 768);

        String content;
        try (var in = getClass().getResourceAsStream("/cache-pairs.tsv")) {
            content = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }

        Map<String, float[]> vectors = new HashMap<>();
        List<Row> rows = new ArrayList<>();
        for (String line : content.lines().toList()) {
            if (line.isBlank() || line.startsWith("#")) continue;
            String[] p = line.split("\t");
            float[] va = vector(embedder, vectors, p[1]);
            float[] vb = vector(embedder, vectors, p[2]);
            rows.add(new Row(p[0], p[1], p[2], dot(va, vb)));
        }

        rows.sort((x, y) -> Double.compare(y.sim(), x.sim()));
        System.out.println("\n相似度  标签  句子对");
        for (Row r : rows) {
            System.out.printf("%.4f  %-4s  %s  |  %s%n", r.sim(), r.label(), r.a(), r.b());
        }

        double minSame = rows.stream().filter(r -> r.label().equals("SAME"))
                .mapToDouble(Row::sim).min().orElse(Double.NaN);
        double maxDiff = rows.stream().filter(r -> r.label().equals("DIFF"))
                .mapToDouble(Row::sim).max().orElse(Double.NaN);
        System.out.printf("%nSAME 最低 = %.4f，DIFF 最高 = %.4f%n", minSame, maxDiff);
        System.out.println(minSame > maxDiff
                ? "存在分隔区间：阈值可选在 (" + String.format("%.4f", maxDiff) + ", "
                + String.format("%.4f", minSame) + ") 之间，偏高取"
                : "两组有重叠：单靠阈值分不开，重叠部分要靠规则排除");
    }

    private static float[] vector(Embedder embedder, Map<String, float[]> cache, String text) throws Exception {
        float[] v = cache.get(text);
        if (v == null) {
            v = embedder.embed(text).block();
            cache.put(text, v);
            Thread.sleep(700);
        }
        return v;
    }

    /** 向量已归一化，余弦相似度 = 点积 */
    private static double dot(float[] a, float[] b) {
        double s = 0;
        for (int i = 0; i < a.length; i++) s += a[i] * b[i];
        return s;
    }
}