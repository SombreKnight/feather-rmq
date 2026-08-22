package io.github.sombreknight.feather.rmq.core;

/**
 * 消费幂等处理器（SPI）。
 *
 * <p>框架默认不开启幂等。用户提供一个 {@code MessageIdempotencyHandler} Bean 即自动启用：
 * 消费前先调用 {@link #isDuplicate(FeatherEnvelope)}，返回 {@code true} 则跳过业务方法；
 * 业务成功后调用 {@link #markConsumed(FeatherEnvelope)} 记录。</p>
 *
 * <p>典型实现：以 {@code messageId + traceId} 为键写入 Redis / DB（带过期时间），
 * 重复消息直接跳过。框架不绑定任何存储，由用户自由实现。</p>
 *
 * @author sombreknight
 * @since 0.1.0
 */
public interface MessageIdempotencyHandler {

    /**
     * 判断消息是否已消费过。
     *
     * @param envelope 消息上下文
     * @return true 表示重复消息，跳过业务处理
     */
    boolean isDuplicate(FeatherEnvelope envelope);

    /**
     * 标记消息已消费。
     *
     * @param envelope 消息上下文
     */
    void markConsumed(FeatherEnvelope envelope);
}
