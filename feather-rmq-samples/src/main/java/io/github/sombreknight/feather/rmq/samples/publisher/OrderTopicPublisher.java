package io.github.sombreknight.feather.rmq.samples.publisher;

import io.github.sombreknight.feather.rmq.annotation.FeatherPublisher;
import io.github.sombreknight.feather.rmq.annotation.FeatherRoute;
import io.github.sombreknight.feather.rmq.core.ExchangeType;
import io.github.sombreknight.feather.rmq.samples.event.OrderPaidEvent;

/**
 * 声明式发布者示例（topic）：exchange = {app}.topic。
 *
 * @author sombreknight
 * @since 0.2.0
 */
@FeatherPublisher(type = ExchangeType.TOPIC)
public interface OrderTopicPublisher {

    @FeatherRoute("order.paid")
    void paid(OrderPaidEvent event);
}
