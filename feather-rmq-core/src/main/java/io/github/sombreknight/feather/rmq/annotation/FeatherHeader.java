package io.github.sombreknight.feather.rmq.annotation;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 消息头注入。
 *
 * <p>标注在 {@link FeatherListener} / {@link FeatherDlqHandler} 方法参数上，
 * 从消息头中取值注入。未声明 {@link #value()} 时支持按类型注入
 * {@link io.github.sombreknight.feather.rmq.core.FeatherEnvelope}（完整消息上下文）。</p>
 *
 * <pre>{@code
 * @FeatherListener(publisher = "order-service", bindKey = "order.created")
 * public void onCreated(OrderCreatedEvent event,
 *                       @FeatherHeader(FeatherHeaders.TRACE_ID) String traceId,
 *                       @FeatherHeader(FeatherHeaders.PUBLISHED_AT) Instant publishedAt) { ... }
 * }</pre>
 *
 * @author sombreknight
 * @since 0.1.0
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.PARAMETER)
public @interface FeatherHeader {

    /**
     * 消息头名称；为空时按参数类型注入 {@link io.github.sombreknight.feather.rmq.core.FeatherEnvelope}。
     */
    String value() default "";
}
