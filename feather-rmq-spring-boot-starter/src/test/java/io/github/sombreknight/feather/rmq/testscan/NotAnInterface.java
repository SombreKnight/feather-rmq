package io.github.sombreknight.feather.rmq.testscan;

import io.github.sombreknight.feather.rmq.annotation.FeatherPublisher;

/**
 * 扫描器测试用普通类：方法标了 {@link FeatherPublisher}，但类不是接口，应被扫描器过滤。
 */
public class NotAnInterface {

    @FeatherPublisher(routingKey = "should.be.filtered")
    public void send(String payload) {
    }
}
