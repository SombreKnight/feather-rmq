package io.github.sombreknight.feather.rmq.annotation;

import io.github.sombreknight.feather.rmq.core.ExchangeType;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 声明式消息发布方法（v1.0）。
 *
 * <p>标注在接口方法上，框架启动时扫描含该注解方法的接口并为接口生成代理 Bean。
 * 与 {@link FeatherListener} 完全对称：{@code @FeatherListener} 标注消费方法，
 * {@code @FeatherPublisher} 标注发布方法。</p>
 *
 * <p>routingKey、type、delay 全部为方法级属性：同一个接口可以混排 direct / topic /
 * 延迟消息，无需拆分接口。发布方法签名为：{@code void 方法名(业务对象 [, Map<String,Object> headers])}。</p>
 *
 * <pre>{@code
 * public interface OrderPublisher {
 *
 *     @FeatherPublisher(routingKey = "order.created")                    // direct 即时
 *     void created(OrderCreatedEvent event);
 *
 *     @FeatherPublisher(routingKey = "order.created", delay = "5m")      // 延迟，消费者无感
 *     void createdLater(OrderCreatedEvent event);
 *
 *     @FeatherPublisher(type = ExchangeType.TOPIC, routingKey = "order.paid")
 *     void paid(OrderPaidEvent event, Map<String, Object> headers);      // 携带自定义头
 * }
 * }</pre>
 *
 * @author sombreknight
 * @since 1.0.0
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface FeatherPublisher {

    /**
     * routingKey（发布者定义的事件语义，如 {@code order.created}）。
     */
    String routingKey();

    /**
     * 消息类型，默认 direct。exchange 由 {@code {app}.type} 自动推导。
     * 延迟消息到期后死信回投同类型业务交换机（topic 延迟消息消费者按 {@code {app}.topic} 订阅）。
     */
    ExchangeType type() default ExchangeType.DIRECT;

    /**
     * 延迟时长，支持 d/h/m/s/ms 后缀，如 {@code "30s"}、{@code "5m"}、{@code "1h"}。
     * 为空表示即时发送。
     */
    String delay() default "";
}
