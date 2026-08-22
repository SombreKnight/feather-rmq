package io.github.sombreknight.feather.rmq;

import io.github.sombreknight.feather.rmq.support.RetryPolicy;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * 重试退避策略单元测试。
 */
class RetryPolicyTest {

    @Test
    void backoff() {
        assertEquals(2, RetryPolicy.backoffSeconds(1));
        assertEquals(10, RetryPolicy.backoffSeconds(2));
        assertEquals(60, RetryPolicy.backoffSeconds(3));
        assertEquals(300, RetryPolicy.backoffSeconds(4));
        assertEquals(1800, RetryPolicy.backoffSeconds(5));
        // 超过 5 次封顶 30min
        assertEquals(1800, RetryPolicy.backoffSeconds(6));
        assertEquals(1800, RetryPolicy.backoffSeconds(100));
    }
}
