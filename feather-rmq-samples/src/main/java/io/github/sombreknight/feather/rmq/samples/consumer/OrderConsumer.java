package io.github.sombreknight.feather.rmq.samples.consumer;

import io.github.sombreknight.feather.rmq.annotation.FeatherDlqHandler;
import io.github.sombreknight.feather.rmq.annotation.FeatherHeader;
import io.github.sombreknight.feather.rmq.annotation.FeatherListener;
import io.github.sombreknight.feather.rmq.core.ExchangeType;
import io.github.sombreknight.feather.rmq.samples.event.OrderCreatedEvent;
import io.github.sombreknight.feather.rmq.samples.event.OrderPaidEvent;
import io.github.sombreknight.feather.rmq.support.FeatherHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.Instant;

/**
 * 声明式消费者示例。
 *
 * <p>同一个类可以声明多个监听器（direct / topic / dlq 兜底），
 * 通过 {@code publisher + bindKey} 关联，用户只写业务方法。</p>
 *
 * @author sombreknight
 * @since 0.1.0
 */
@Component
public class OrderConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderConsumer.class);

    /**
     * direct 精确订阅：queue = {producer}.{consumer}.order.created，
     * 失败自动重试（默认 5 次指数退避），耗尽后进 DLQ。
     */
    @FeatherListener(bindKey = "order.created")
    public void onCreated(OrderCreatedEvent event,
                          @FeatherHeader(FeatherHeaders.TRACE_ID) String traceId,
                          @FeatherHeader(FeatherHeaders.PUBLISHED_AT) Instant publishedAt) {
        log.info("[direct] order.created received: {} traceId={} publishedAt={}", event, traceId, publishedAt);
    }

    /**
     * topic 通配订阅：bindKey = order.# 收全部订单事件。
     * 通配订阅的消息类型不固定，这里演示原始 JSON 字符串入参。
     */
    @FeatherListener(type = ExchangeType.TOPIC, bindKey = "order.#")
    public void onAllOrder(String rawJson,
                           @FeatherHeader(FeatherHeaders.PUBLISHER_APP) String publisherApp) {
        log.info("[topic] order.# received from {}: {}", publisherApp, rawJson);
    }

    /**
     * 触发重试链路的示例：始终抛异常，maxRetry=0 表示失败直接进 DLQ（快速验证死信链路）。
     */
    @FeatherListener(bindKey = "order.fail", maxRetry = 0)
    public void onFail(OrderPaidEvent event) {
        throw new IllegalStateException("simulated failure for retry/dql demo: " + event);
    }

    /**
     * 死信兜底：order.created 重试耗尽后进入 DLQ，这里人工兜底处理。
     */
    @FeatherDlqHandler(bindKey = "order.created")
    public void onDeadCreated(OrderCreatedEvent event,
                              @FeatherHeader(FeatherHeaders.DEAD_REASON) String deadReason) {
        log.error("[dlq] order.created dead message: {} reason={}", event, deadReason);
    }
}
