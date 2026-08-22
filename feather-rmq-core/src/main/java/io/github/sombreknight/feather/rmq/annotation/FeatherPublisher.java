package io.github.sombreknight.feather.rmq.annotation;

import io.github.sombreknight.feather.rmq.core.ExchangeType;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 声明式消息发布者（接口代理，v0.2）。
 *
 * <p>标注在接口上，框架启动时自动生成代理实现并注册为 Spring Bean。
 * 接口方法通过 {@link FeatherRoute} 声明 routingKey 与可选延迟，方法参数为消息体（单个），
 * 方法必须返回 {@code void}。</p>
 *
 * <pre>{@code
 * @FeatherPublisher(type = ExchangeType.TOPIC)
 * public interface OrderPublisher {
 *
 *     @FeatherRoute("order.created")
 *     void created(OrderCreatedEvent event);
 *
 *     @FeatherRoute(value = "order.created", delay = "5m")
 *     void createdLater(OrderCreatedEvent event);
 * }
 * }</pre>
 *
 * @author sombreknight
 * @since 0.2.0
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.TYPE)
public @interface FeatherPublisher {

    /**
     * 消息类型，默认 direct。exchange 由 {@code {app}.type} 自动推导。
     */
    ExchangeType type() default ExchangeType.DIRECT;
}
