package io.github.sombreknight.feather.rmq.testscan;

import io.github.sombreknight.feather.rmq.annotation.FeatherPublisher;

import java.util.Map;

/**
 * 扫描器测试用发布接口（starter 测试 classpath 下，供 FeatherPublisherRegistrarTest 扫描）。
 */
public interface OrderPublisher {

    @FeatherPublisher(routingKey = "order.created")
    void created(String payload);

    @FeatherPublisher(type = io.github.sombreknight.feather.rmq.core.ExchangeType.TOPIC,
            routingKey = "order.paid", delay = "5s")
    void paid(String payload, Map<String, Object> headers);
}
