package io.github.sombreknight.feather.rmq.core;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link QueueType}：声明参数附加与 quorum 限制 fail-fast 校验。
 */
class QueueTypeTest {

    @Test
    void classicDoesNotAddQueueTypeArgument() {
        Map<String, Object> args = new HashMap<>();
        args.put("x-dead-letter-exchange", "order-service.direct");

        Map<String, Object> result = QueueType.CLASSIC.withArguments(args);

        assertThat(result).containsEntry("x-dead-letter-exchange", "order-service.direct")
                .doesNotContainKey("x-queue-type");
        // 不修改入参
        assertThat(args).doesNotContainKey("x-queue-type");
    }

    @Test
    void quorumAddsQueueTypeArgumentOnTopOfBaseArgs() {
        Map<String, Object> args = new HashMap<>();
        args.put("x-dead-letter-exchange", "order-service.direct");
        args.put("x-dead-letter-routing-key", "order.created");

        Map<String, Object> result = QueueType.QUORUM.withArguments(args);

        assertThat(result)
                .containsEntry("x-queue-type", "quorum")
                .containsEntry("x-dead-letter-exchange", "order-service.direct")
                .containsEntry("x-dead-letter-routing-key", "order.created");
    }

    @Test
    void quorumHandlesNullBaseArgs() {
        assertThat(QueueType.QUORUM.withArguments(null)).containsEntry("x-queue-type", "quorum");
        assertThat(QueueType.CLASSIC.withArguments(null)).isEmpty();
    }

    @Test
    void classicSkipsValidation() {
        // 任意声明参数组合对 classic 都合法，不抛异常
        QueueType.CLASSIC.validate("q", false, true, true);
    }

    @Test
    void quorumRejectsNonDurable() {
        assertThatThrownBy(() -> QueueType.QUORUM.validate("q", false, false, false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("durable");
    }

    @Test
    void quorumRejectsExclusive() {
        assertThatThrownBy(() -> QueueType.QUORUM.validate("q", true, true, false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("exclusive");
    }

    @Test
    void quorumRejectsAutoDelete() {
        assertThatThrownBy(() -> QueueType.QUORUM.validate("q", true, false, true))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("auto-delete");
    }

    @Test
    void quorumAcceptsFrameworkStyleDeclaration() {
        // 框架声明：durable=true, exclusive=false, autoDelete=false —— 天然满足
        QueueType.QUORUM.validate("order-service.app.order.created", true, false, false);
    }
}
