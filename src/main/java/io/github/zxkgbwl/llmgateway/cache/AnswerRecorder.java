package io.github.zxkgbwl.llmgateway.cache;

import io.github.zxkgbwl.llmgateway.provider.FinishReason;
import io.github.zxkgbwl.llmgateway.provider.StreamEvent;
import io.github.zxkgbwl.llmgateway.provider.Usage;
import reactor.core.publisher.Flux;

import java.util.function.Consumer;


/**
 * 边转发边拼回答；收到 Finished(STOP) 且回答非空时交给 onCacheable。
 *
 * AnswerRecorder 是 Gateway 中连接“模型流”和“缓存系统”的桥梁。
 * - record()：观察真实模型输出，收集完整文本和 Usage，在正常结束时触发缓存回调。
 * - replay()：将缓存中的完整回答转换成统一的流事件，让缓存命中也能复用原来的 SSE 输出链路。
 */

public class AnswerRecorder {
    private final StringBuilder text = new StringBuilder() ;
    private Usage usage;



    public Flux<StreamEvent> record(Flux<StreamEvent> events, Consumer<CachedAnswer> onCacheable ) {
        return events.doOnNext(event -> {
            switch(event) {
                case StreamEvent.TextDelta d -> text.append(d.text());
                case StreamEvent.UsageUpdate u -> usage = u.usage();
                case StreamEvent.Finished f -> {
                    if (f.reason() == FinishReason.STOP && !text.isEmpty()) {
                        onCacheable.accept(CachedAnswer.of(text.toString(), usage));
                    }
                }
                case StreamEvent.StreamError err -> {}
            }
        });
    }


    /** 命中时回放：一次性发完整段文本，不模拟逐字输出 */
    public static Flux<StreamEvent> replay(CachedAnswer a) {
        return Flux.just(new StreamEvent.TextDelta(a.text()),
                new StreamEvent.UsageUpdate(a.toUsage()),
                new StreamEvent.Finished(FinishReason.STOP, "cache"));
    }


}
