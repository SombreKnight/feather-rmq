package io.github.sombreknight.feather.rmq;

import io.github.sombreknight.feather.rmq.core.ExchangeType;
import io.github.sombreknight.feather.rmq.support.NamingStrategy;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * 命名约定单元测试。
 */
class NamingStrategyTest {

    @Test
    void exchange() {
        assertEquals("order-service.direct", NamingStrategy.exchange("order-service", ExchangeType.DIRECT));
        assertEquals("order-service.topic", NamingStrategy.exchange("order-service", ExchangeType.TOPIC));
    }

    @Test
    void queue() {
        assertEquals("order-service.payment-service.order.created",
                NamingStrategy.queue("order-service", "payment-service", "order.created"));
        assertEquals("order-service.notify-service.order",
                NamingStrategy.queue("order-service", "notify-service", "order.#"));
        assertEquals("order-service.notify-service.order.paid",
                NamingStrategy.queue("order-service", "notify-service", "order.*.paid"));
    }

    @Test
    void dlq() {
        assertEquals("order-service.payment-service.order.created.dlq",
                NamingStrategy.dlqQueue("order-service.payment-service.order.created"));
    }

    @Test
    void delayQueue() {
        assertEquals("order-service.direct.delay.order.created.300s",
                NamingStrategy.delayQueue("order-service.direct", "order.created", 300));
        assertEquals("order-service.direct.delay.order.10s",
                NamingStrategy.delayQueue("order-service.direct", "order.#", 10));
    }
}
