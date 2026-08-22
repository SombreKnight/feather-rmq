package io.github.sombreknight.feather.rmq.annotation;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 声明式发布方法的路由声明（配合 {@link FeatherPublisher}）。
 *
 * @author sombreknight
 * @since 0.2.0
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface FeatherRoute {

    /**
     * routingKey（发布者定义的事件语义，如 {@code order.created}）。
     */
    String value();

    /**
     * 延迟时长，支持 d/h/m/s/ms 后缀，如 {@code "30s"}、{@code "5m"}、{@code "1h"}。
     * 为空表示即时发送。
     */
    String delay() default "";
}
