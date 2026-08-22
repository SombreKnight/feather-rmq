package io.github.sombreknight.feather.rmq.samples.event;

/**
 * 订单创建事件。
 */
public record OrderCreatedEvent(Long orderId, String goods, Integer amount) {
}
