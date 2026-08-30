package io.github.sombreknight.feather.rmq.core;

import java.util.HashMap;
import java.util.Map;

/**
 * 队列类型（RabbitMQ {@code x-queue-type}）。
 *
 * <p>{@link #CLASSIC} 为默认，兼容任意 RabbitMQ 版本；{@link #QUORUM} 为 RabbitMQ 3.8+
 * 引入、4.x 集群高可用的标准方案（Raft 共识，队列在集群节点间复制，节点故障自动接管），
 * 4.x 已移除经典镜像（ha-mode policy），quorum 是集群高可用的唯一内置途径。</p>
 *
 * @author sombreknight
 * @since 1.1.0
 */
public enum QueueType {

    /** 经典队列（默认）：单副本，兼容任意版本，无额外限制 */
    CLASSIC,

    /** 仲裁队列：集群高可用；需 RabbitMQ 3.13+（延迟/重试链路的 per-message TTL 依赖） */
    QUORUM;

    /**
     * 附加队列类型声明参数：quorum 附加 {@code x-queue-type=quorum}，classic 原样返回。
     *
     * @param baseArgs 已有声明参数（如延迟队列的 DLX 参数），可为 {@code null}
     * @return 新参数 Map（不修改入参）
     */
    public Map<String, Object> withArguments(Map<String, Object> baseArgs) {
        Map<String, Object> args = baseArgs == null ? new HashMap<>() : new HashMap<>(baseArgs);
        if (this == QUORUM) {
            args.put("x-queue-type", "quorum");
        }
        return args;
    }

    /**
     * fail-fast 校验声明参数是否满足该队列类型的约束。
     * quorum 队列必须 durable，不支持 exclusive / auto-delete（框架声明天然满足，
     * 校验防止未来改动声明参数时静默失效）。
     *
     * @param queueName  队列名（仅用于错误信息）
     * @param durable    是否 durable
     * @param exclusive  是否 exclusive
     * @param autoDelete 是否 auto-delete
     */
    public void validate(String queueName, boolean durable, boolean exclusive, boolean autoDelete) {
        if (this != QUORUM) {
            return;
        }
        if (!durable) {
            throw new IllegalArgumentException("quorum queue must be durable: " + queueName);
        }
        if (exclusive) {
            throw new IllegalArgumentException("quorum queue does not support exclusive: " + queueName);
        }
        if (autoDelete) {
            throw new IllegalArgumentException("quorum queue does not support auto-delete: " + queueName);
        }
    }
}
