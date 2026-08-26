package io.github.sombreknight.feather.rmq.core;

import org.springframework.amqp.core.Message;

/**
 * 发送失败兜底 SPI（v1.0）。
 *
 * <p>发布者确认链路中，消息经 nack / 不可路由 / 超时未确认 三种失败统一退避重发，
 * 重发耗尽后调用 {@link #onFailure(SendFailureContext)}。框架默认实现只打 error 日志；
 * 业务方需要落库 / 告警时自行注册 {@code SendFailureHandler} Bean 覆盖。</p>
 *
 * @author sombreknight
 * @since 1.0.0
 */
public interface SendFailureHandler {

    /**
     * 重发耗尽，消息最终失败。
     */
    void onFailure(SendFailureContext context);

    /**
     * 失败上下文。
     */
    record SendFailureContext(String correlationId, Message message, String exchange,
                              String routingKey, String reason, int attempts) {
    }
}
