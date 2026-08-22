package io.github.sombreknight.feather.rmq.support;

/**
 * 重试退避策略。
 *
 * <p>与旧 common-sdk 的设计保持一致：第 1~5 次重试分别延迟
 * 2s / 10s / 1min / 5min / 30min，超过 5 次后按 30min 封顶。</p>
 *
 * @author sombreknight
 * @since 0.1.0
 */
public final class RetryPolicy {

    /** 第 N 次重试（1-based）的延迟秒数 */
    private static final long[] BACKOFF_SECONDS = {2, 10, 60, 300, 1800};

    private RetryPolicy() {
    }

    /**
     * 第 {@code retryCount} 次重试的延迟秒数（retryCount 从 1 开始）。
     */
    public static long backoffSeconds(int retryCount) {
        if (retryCount <= 1) {
            return BACKOFF_SECONDS[0];
        }
        if (retryCount > BACKOFF_SECONDS.length) {
            return BACKOFF_SECONDS[BACKOFF_SECONDS.length - 1];
        }
        return BACKOFF_SECONDS[retryCount - 1];
    }
}
