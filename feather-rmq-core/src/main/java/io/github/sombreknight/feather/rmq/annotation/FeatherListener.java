package io.github.sombreknight.feather.rmq.annotation;

import io.github.sombreknight.feather.rmq.core.ExchangeType;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 声明式消息消费者。
 *
 * <p>标注在 Spring Bean 的方法上，框架启动时自动完成：交换机/队列/绑定声明、
 * 消息监听容器创建与并发配置。用户只关心业务方法本身。</p>
 *
 * <p>命名约定（详见 {@code NamingStrategy}）：</p>
 * <ul>
 *     <li>exchange = {@code {producer_app}.direct} / {@code {producer_app}.topic}</li>
 *     <li>queue = {@code {producer_app}.{consumer_app}.{bindKey}}（topic 的 bindKey 去除通配符），可被 {@link #queueName()} 覆盖</li>
 *     <li>死信队列 = 原队列名 + {@code .dlq}，由 {@link FeatherDlqHandler} 兜底处理</li>
 * </ul>
 *
 * <p>消费失败（方法抛异常）自动进入重试链路：指数退避重投，超过 {@link #maxRetry()} 次后
 * 进入死信队列。用户方法永远不需要接触 channel / ack。</p>
 *
 * @author sombreknight
 * @since 0.1.0
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface FeatherListener {

    /**
     * 发布者应用名。exchange 由此推导：{@code {publisher}.direct|topic}。
     * 默认为空，表示"订阅当前应用自己发布的消息"。
     */
    String publisher() default "";

    /**
     * 绑定键（binding key）。direct 下与发布者 routingKey 精确相等；
     * topic 下支持 {@code *} / {@code #} 通配符。
     */
    String bindKey();

    /**
     * 消息类型，默认 direct。
     */
    ExchangeType type() default ExchangeType.DIRECT;

    /**
     * 队列名覆盖。默认按约定自动生成，仅在需要对接已有队列等特殊场景显式指定。
     */
    String queueName() default "";

    /**
     * 最大重试次数，默认 5。{@code 0} 表示失败直接进死信队列，{@code -1} 表示永不进死信队列（无限重试）。
     */
    int maxRetry() default 5;

    /**
     * 并发消费者数（含上限），默认 5。
     */
    int concurrency() default 5;
}
