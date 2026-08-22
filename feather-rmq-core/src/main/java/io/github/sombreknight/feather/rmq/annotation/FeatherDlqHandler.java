package io.github.sombreknight.feather.rmq.annotation;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 死信队列兜底消费者。
 *
 * <p>标注在 Spring Bean 的方法上，处理 {@link FeatherListener} 对应队列重试耗尽后的死信消息。
 * 通过 {@code publisher + bindKey} 与普通监听器关联（允许同一个类同时声明两者）。</p>
 *
 * <p>未提供兜底消费者时，死信消息停留在 DLQ 队列中，便于人工排障。</p>
 *
 * @author sombreknight
 * @since 0.1.0
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface FeatherDlqHandler {

    /**
     * 发布者应用名，与 {@link FeatherListener#publisher()} 保持一致。
     */
    String publisher() default "";

    /**
     * 绑定键，与 {@link FeatherListener#bindKey()} 保持一致。
     */
    String bindKey();
}
