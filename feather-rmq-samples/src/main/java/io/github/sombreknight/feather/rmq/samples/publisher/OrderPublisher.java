package io.github.sombreknight.feather.rmq.samples.publisher;

import io.github.sombreknight.feather.rmq.annotation.FeatherPublisher;
import io.github.sombreknight.feather.rmq.annotation.FeatherRoute;
import io.github.sombreknight.feather.rmq.samples.event.OrderCreatedEvent;

/**
 * 声明式发布者示例（direct）：框架自动生成代理实现并注册为 Bean（bean 名 = 接口名首字母小写），
 * 直接注入使用即可，无需手动调用 FeatherProducer。
 *
 * @author sombreknight
 * @since 0.2.0
 */
@FeatherPublisher(type = io.github.sombreknight.feather.rmq.core.ExchangeType.DIRECT)
public interface OrderPublisher {

    /**
     * 即时发布：exchange = {app}.direct，routingKey = order.created
     */
    @FeatherRoute("order.created")
    void created(OrderCreatedEvent event);

    /**
     * 延迟 5s 发布，消费者无感。
     */
    @FeatherRoute(value = "order.created", delay = "5s")
    void createdLater(OrderCreatedEvent event);
}
