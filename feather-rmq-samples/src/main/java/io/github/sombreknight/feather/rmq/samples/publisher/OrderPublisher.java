package io.github.sombreknight.feather.rmq.samples.publisher;

import io.github.sombreknight.feather.rmq.annotation.FeatherPublisher;
import io.github.sombreknight.feather.rmq.core.ExchangeType;
import io.github.sombreknight.feather.rmq.samples.event.OrderCreatedEvent;
import io.github.sombreknight.feather.rmq.samples.event.OrderPaidEvent;

import java.util.Map;

/**
 * 声明式发布者示例（v1.0 注解模型）。
 *
 * <p>接口本身零注解；每个发布方法标注 {@link FeatherPublisher}，routingKey / type / delay
 * 全部为方法级属性。direct / topic / 延迟消息可以在同一个接口中混排，无需拆分接口。
 * 框架启动时扫描含 {@link FeatherPublisher} 方法的接口并注册代理 Bean
 * （bean 名 = 接口名首字母小写），直接注入即可。</p>
 *
 * @author sombreknight
 * @since 0.2.0
 */
public interface OrderPublisher {

    /**
     * direct 即时发布：exchange = {app}.direct，routingKey = order.created
     */
    @FeatherPublisher(routingKey = "order.created")
    void created(OrderCreatedEvent event);

    /**
     * 延迟 5s 发布（direct），消费者无感。
     */
    @FeatherPublisher(routingKey = "order.created", delay = "5s")
    void createdLater(OrderCreatedEvent event);

    /**
     * topic 发布：exchange = {app}.topic，routingKey = order.paid，
     * 同时携带自定义头（消费者经 FeatherMessage.getHeader("x-biz-source") 读取）。
     */
    @FeatherPublisher(type = ExchangeType.TOPIC, routingKey = "order.paid")
    void paid(OrderPaidEvent event, Map<String, Object> headers);
}
