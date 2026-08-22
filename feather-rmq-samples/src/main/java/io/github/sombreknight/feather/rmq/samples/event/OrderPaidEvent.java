package io.github.sombreknight.feather.rmq.samples.event;

/**
 * 订单支付事件。
 */
public record OrderPaidEvent(Long orderId, Long paidAt) {
}
