package io.github.sombreknight.feather.rmq.samples.web;

import io.github.sombreknight.feather.rmq.core.FeatherProducer;
import io.github.sombreknight.feather.rmq.samples.event.OrderCreatedEvent;
import io.github.sombreknight.feather.rmq.samples.event.OrderPaidEvent;
import jakarta.annotation.Resource;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

/**
 * 发送示例：通过 HTTP 触发各种发送场景。
 *
 * <pre>
 * GET /send/direct    → direct 发送 order.created
 * GET /send/topic     → topic 发送 order.paid
 * GET /send/delay     → 延迟 10s 发送 order.created
 * GET /send/fail      → 发送 order.fail（消费者恒抛异常，观察重试退避与 DLQ）
 * </pre>
 *
 * @author sombreknight
 * @since 0.1.0
 */
@RestController
@RequestMapping("/send")
public class ProducerController {

    @Resource
    private FeatherProducer producer;

    @GetMapping("/direct")
    public String direct() {
        long orderId = ThreadLocalRandom.current().nextLong(100000);
        producer.direct("order.created",
                new OrderCreatedEvent(orderId, "feather book", 99));
        return "direct sent: order.created";
    }

    @GetMapping("/topic")
    public String topic() {
        producer.topic("order.paid",
                new OrderPaidEvent(ThreadLocalRandom.current().nextLong(100000), System.currentTimeMillis()));
        return "topic sent: order.paid";
    }

    @GetMapping("/delay")
    public String delay() {
        producer.delay("order.created",
                new OrderCreatedEvent(ThreadLocalRandom.current().nextLong(100000), "delay book", 19),
                Duration.ofSeconds(10));
        return "delay sent: order.created in 10s";
    }

    @GetMapping("/fail")
    public String fail() {
        producer.direct("order.fail",
                new OrderPaidEvent(ThreadLocalRandom.current().nextLong(100000), System.currentTimeMillis()));
        return "fail sent: order.fail (consumer always throws)";
    }
}
