package io.github.sombreknight.feather.rmq.core;

/**
 * 消息类型（交换机类型）。
 *
 * <p>feather-rmq 只关心两类消息：direct（点对点精确路由）与 topic（通配符主题订阅），
 * 其余交换机类型一概不支持，保持框架简单。</p>
 *
 * @author sombreknight
 * @since 0.1.0
 */
public enum ExchangeType {

    /** 精确匹配：发布者 routingKey 与消费者 bindKey 完全相等 */
    DIRECT,

    /** 通配符匹配：bindKey 支持 {@code *}（一个词）与 {@code #}（零或多个词） */
    TOPIC;

    /**
     * 交换机名后缀。
     */
    public String suffix() {
        return name().toLowerCase();
    }
}
