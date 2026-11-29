package io.smallrye.faulttolerance.core.metrics;

import static io.smallrye.faulttolerance.core.FaultToleranceContextUtil.sync;
import static io.smallrye.faulttolerance.core.Invocation.invocation;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

import org.junit.jupiter.api.Test;

import io.smallrye.faulttolerance.core.FaultToleranceStrategy;
import io.smallrye.faulttolerance.core.circuit.breaker.CircuitBreaker;
import io.smallrye.faulttolerance.core.circuit.breaker.CircuitBreakerEvents;
import io.smallrye.faulttolerance.core.fallback.Fallback;
import io.smallrye.faulttolerance.core.fallback.FallbackFunction;
import io.smallrye.faulttolerance.core.stopwatch.TestStopwatch;
import io.smallrye.faulttolerance.core.time.TimeSource;
import io.smallrye.faulttolerance.core.timer.TestTimer;
import io.smallrye.faulttolerance.core.util.ExceptionDecision;
import io.smallrye.faulttolerance.core.util.SetBasedExceptionDecision;
import io.smallrye.faulttolerance.core.util.SetOfThrowables;
import io.smallrye.faulttolerance.core.util.TestException;

public class CircuitBreakerMetricsTest {
    private static final SetOfThrowables TEST_EXCEPTION = SetOfThrowables.create(TestException.class);

    // a controllable time source; values are set in milliseconds and read in nanoseconds
    private static final class FakeTimeSource implements TimeSource {
        private final AtomicLong nanos = new AtomicLong(0);

        void setCurrentTimeMillis(long millis) {
            nanos.set(millis * 1_000_000);
        }

        @Override
        public long nanoTime() {
            return nanos.get();
        }
    }

    private static final class CapturingRecorder implements MetricsRecorder {
        BooleanSupplier isClosed;
        BooleanSupplier isOpen;
        BooleanSupplier isHalfOpen;
        LongSupplier timeInClosed;
        LongSupplier timeInOpen;
        LongSupplier timeInHalfOpen;
        int openedTotal;

        @Override
        public void executionFinished(boolean succeeded, boolean fallbackDefined, boolean fallbackApplied, long duration) {
        }

        @Override
        public void retryAttempted() {
        }

        @Override
        public void retryValueReturned(boolean retried) {
        }

        @Override
        public void retryExceptionNotRetryable(boolean retried) {
        }

        @Override
        public void retryMaxRetriesReached(boolean retried) {
        }

        @Override
        public void retryMaxDurationReached(boolean retried) {
        }

        @Override
        public void timeoutFinished(boolean timedOut, long time) {
        }

        @Override
        public void circuitBreakerFinished(CircuitBreakerEvents.Result result) {
        }

        @Override
        public void circuitBreakerMovedToOpen() {
            openedTotal++;
        }

        @Override
        public void registerCircuitBreakerIsClosed(BooleanSupplier supplier) {
            isClosed = supplier;
        }

        @Override
        public void registerCircuitBreakerIsOpen(BooleanSupplier supplier) {
            isOpen = supplier;
        }

        @Override
        public void registerCircuitBreakerIsHalfOpen(BooleanSupplier supplier) {
            isHalfOpen = supplier;
        }

        @Override
        public void registerCircuitBreakerTimeSpentInClosed(LongSupplier supplier) {
            timeInClosed = supplier;
        }

        @Override
        public void registerCircuitBreakerTimeSpentInOpen(LongSupplier supplier) {
            timeInOpen = supplier;
        }

        @Override
        public void registerCircuitBreakerTimeSpentInHalfOpen(LongSupplier supplier) {
            timeInHalfOpen = supplier;
        }

        @Override
        public void bulkheadDecisionMade(boolean accepted) {
        }

        @Override
        public void registerBulkheadExecutionsRunning(LongSupplier supplier) {
        }

        @Override
        public void registerBulkheadExecutionsWaiting(LongSupplier supplier) {
        }

        @Override
        public void updateBulkheadRunningDuration(long time) {
        }

        @Override
        public void updateBulkheadWaitingDuration(long time) {
        }

        @Override
        public void rateLimitDecisionMade(boolean permitted) {
        }
    }

    private static final class CircuitBreakerOperation implements MeteredOperation {
        @Override
        public boolean enabled() {
            return true;
        }

        @Override
        public boolean mayBeAsynchronous() {
            return false;
        }

        @Override
        public boolean hasBulkhead() {
            return false;
        }

        @Override
        public int bulkheadLimit() {
            return 0;
        }

        @Override
        public int bulkheadQueueSize() {
            return 0;
        }

        @Override
        public boolean hasCircuitBreaker() {
            return true;
        }

        @Override
        public long circuitBreakerDelay() {
            return 0;
        }

        @Override
        public int circuitBreakerRequestVolumeThreshold() {
            return 1;
        }

        @Override
        public double circuitBreakerFailureRatio() {
            return 1.0;
        }

        @Override
        public int circuitBreakerSuccessThreshold() {
            return 1;
        }

        @Override
        public boolean hasFallback() {
            return false;
        }

        @Override
        public boolean hasRateLimit() {
            return false;
        }

        @Override
        public int rateLimitLimit() {
            return 0;
        }

        @Override
        public long rateLimitWindow() {
            return 0;
        }

        @Override
        public long rateLimitMinSpacing() {
            return 0;
        }

        @Override
        public boolean hasRetry() {
            return false;
        }

        @Override
        public int retryMaxRetries() {
            return 0;
        }

        @Override
        public long retryMaxDuration() {
            return 0;
        }

        @Override
        public boolean hasTimeout() {
            return false;
        }

        @Override
        public long timeoutDuration() {
            return 0;
        }

        @Override
        public String name() {
            return "mock";
        }

        @Override
        public Object cacheKey() {
            return name();
        }
    }

    // MetricsCollector -> Fallback -> CircuitBreaker -> Invocation
    private static MetricsCollector<String> newCollector(CircuitBreaker<String> circuitBreaker,
            CapturingRecorder recorder, FakeTimeSource timeSource) {
        Fallback<String> fallback = new Fallback<>(circuitBreaker, "test invocation",
                FallbackFunction.ignore(), ExceptionDecision.IGNORE);
        return new MetricsCollector<>(fallback, recorder, new CircuitBreakerOperation(), timeSource);
    }

    private static CircuitBreaker<String> newCircuitBreaker(int successThreshold) {
        // zero delay: the fake time source drives the metrics, while the breaker's own
        // delay check uses the separate TestStopwatch and must not block the transitions
        return new CircuitBreaker<>(invocation(), "test invocation",
                new SetBasedExceptionDecision(TEST_EXCEPTION, SetOfThrowables.EMPTY, false),
                0, 1, 1.0, successThreshold, new TestStopwatch(), new TestTimer());
    }

    private static void failOnce(MetricsCollector<String> collector) {
        assertThatThrownBy(collector.apply(sync(TestException::doThrow))::awaitBlocking)
                .isExactlyInstanceOf(TestException.class);
    }

    private static long millis(long value) {
        return value * 1_000_000;
    }

    @Test
    public void timeInStateUsesRealPreviousState() throws Throwable {
        FakeTimeSource timeSource = new FakeTimeSource();
        CircuitBreaker<String> circuitBreaker = newCircuitBreaker(2);
        CapturingRecorder recorder = new CapturingRecorder();
        MetricsCollector<String> collector = newCollector(circuitBreaker, recorder, timeSource);

        timeSource.setCurrentTimeMillis(0);

        // 10000: closed -> open
        timeSource.setCurrentTimeMillis(10000);
        failOnce(collector);
        assertThat(recorder.isOpen.getAsBoolean()).isTrue();
        assertThat(recorder.openedTotal).isEqualTo(1);

        // 15000: open -> half-open (one probe allowed, success threshold 2 keeps it half-open)
        timeSource.setCurrentTimeMillis(15000);
        assertThat(collector.apply(sync(() -> "probe1")).awaitBlocking()).isEqualTo("probe1");
        assertThat(recorder.isHalfOpen.getAsBoolean()).isTrue();

        // 16000: half-open probe failure -> open; the half-open dwell must be counted as half-open
        timeSource.setCurrentTimeMillis(16000);
        failOnce(collector);
        assertThat(recorder.isOpen.getAsBoolean()).isTrue();
        assertThat(recorder.openedTotal).isEqualTo(2);

        // 21000: open -> half-open
        timeSource.setCurrentTimeMillis(21000);
        assertThat(collector.apply(sync(() -> "probe2")).awaitBlocking()).isEqualTo("probe2");
        assertThat(recorder.isHalfOpen.getAsBoolean()).isTrue();

        // 23000: half-open -> closed
        timeSource.setCurrentTimeMillis(23000);
        assertThat(collector.apply(sync(() -> "probe3")).awaitBlocking()).isEqualTo("probe3");
        assertThat(recorder.isClosed.getAsBoolean()).isTrue();

        timeSource.setCurrentTimeMillis(30000);
        assertThat(recorder.timeInClosed.getAsLong()).isEqualTo(millis(17000));
        assertThat(recorder.timeInOpen.getAsLong()).isEqualTo(millis(10000));
        assertThat(recorder.timeInHalfOpen.getAsLong()).isEqualTo(millis(3000));
    }

    @Test
    public void resetIsVisibleAndTimeInStateAccountsForIt() {
        FakeTimeSource timeSource = new FakeTimeSource();
        CircuitBreaker<String> circuitBreaker = newCircuitBreaker(1);
        CapturingRecorder recorder = new CapturingRecorder();
        MetricsCollector<String> collector = newCollector(circuitBreaker, recorder, timeSource);

        timeSource.setCurrentTimeMillis(0);

        // 10000: closed -> open
        timeSource.setCurrentTimeMillis(10000);
        failOnce(collector);
        assertThat(recorder.openedTotal).isEqualTo(1);

        // 12000: reset -> closed; state.current must report closed afterwards
        timeSource.setCurrentTimeMillis(12000);
        circuitBreaker.reset();
        assertThat(recorder.isClosed.getAsBoolean()).isTrue();
        assertThat(recorder.isOpen.getAsBoolean()).isFalse();
        assertThat(recorder.isHalfOpen.getAsBoolean()).isFalse();

        // between 12000 and 20000, the breaker reports closed
        timeSource.setCurrentTimeMillis(15000);
        assertThat(recorder.isClosed.getAsBoolean()).isTrue();

        // 20000: closed -> open again
        timeSource.setCurrentTimeMillis(20000);
        failOnce(collector);
        assertThat(recorder.openedTotal).isEqualTo(2);
        assertThat(recorder.isOpen.getAsBoolean()).isTrue();

        timeSource.setCurrentTimeMillis(25000);
        assertThat(recorder.timeInClosed.getAsLong()).isEqualTo(millis(18000));
        assertThat(recorder.timeInOpen.getAsLong()).isEqualTo(millis(7000));
        assertThat(recorder.timeInHalfOpen.getAsLong()).isZero();
    }

    @Test
    public void collectorsSharingCircuitBreakerReportSameCurrentState() {
        FakeTimeSource timeSource = new FakeTimeSource();
        CircuitBreaker<String> circuitBreaker = newCircuitBreaker(1);

        // first collector is created while the breaker is closed
        CapturingRecorder firstRecorder = new CapturingRecorder();
        MetricsCollector<String> firstCollector = newCollector(circuitBreaker, firstRecorder, timeSource);
        assertThat(firstRecorder.isClosed.getAsBoolean()).isTrue();

        timeSource.setCurrentTimeMillis(10000);
        failOnce(firstCollector);
        assertThat(firstRecorder.isOpen.getAsBoolean()).isTrue();

        // a second collector created while the breaker is open starts in the OPEN state, not CLOSED
        CapturingRecorder secondRecorder = new CapturingRecorder();
        MetricsCollector<String> secondCollector = newCollector(circuitBreaker, secondRecorder, timeSource);
        assertThat(secondRecorder.isOpen.getAsBoolean()).isTrue();
        assertThat(secondRecorder.isClosed.getAsBoolean()).isFalse();

        // both collectors observe the reset and converge to CLOSED
        timeSource.setCurrentTimeMillis(12000);
        circuitBreaker.reset();
        assertThat(firstRecorder.isClosed.getAsBoolean()).isTrue();
        assertThat(secondRecorder.isClosed.getAsBoolean()).isTrue();

        // a transition triggered through the second collector is visible to both
        timeSource.setCurrentTimeMillis(13000);
        failOnce(secondCollector);
        assertThat(firstRecorder.isOpen.getAsBoolean()).isTrue();
        assertThat(secondRecorder.isOpen.getAsBoolean()).isTrue();
        assertThat(firstRecorder.openedTotal).isEqualTo(2);
        assertThat(secondRecorder.openedTotal).isEqualTo(1);

        // each collector counts time only from its own creation
        timeSource.setCurrentTimeMillis(14000);
        // first: closed 0..10000 (10ms) + 12000..13000 (1ms); open 10000..12000 (2ms) + 13000..14000 (1ms)
        assertThat(firstRecorder.timeInClosed.getAsLong()).isEqualTo(millis(11000));
        assertThat(firstRecorder.timeInOpen.getAsLong()).isEqualTo(millis(3000));
        // second: created at 10000 in OPEN; closed only 12000..13000 (1ms); open 10000..12000 + 13000..14000 (3ms)
        assertThat(secondRecorder.timeInClosed.getAsLong()).isEqualTo(millis(1000));
        assertThat(secondRecorder.timeInOpen.getAsLong()).isEqualTo(millis(3000));
    }

    @Test
    public void collectorWithoutCircuitBreakerInChainKeepsDefaultMetrics() throws Throwable {
        // hasCircuitBreaker() reports true (e.g. enabled flag evaluated separately),
        // but the strategy chain contains no circuit breaker because it was disabled
        FakeTimeSource timeSource = new FakeTimeSource();
        CapturingRecorder recorder = new CapturingRecorder();

        MetricsCollector<String> collector = new MetricsCollector<>(invocation(), recorder,
                new CircuitBreakerOperation(), timeSource);

        timeSource.setCurrentTimeMillis(1000);
        assertThat(collector.apply(sync(() -> "foobar")).awaitBlocking()).isEqualTo("foobar");

        assertThat(recorder.isClosed.getAsBoolean()).isTrue();
        assertThat(recorder.isOpen.getAsBoolean()).isFalse();
        assertThat(recorder.isHalfOpen.getAsBoolean()).isFalse();
        assertThat(recorder.timeInClosed.getAsLong()).isEqualTo(millis(1000));
        assertThat(recorder.timeInOpen.getAsLong()).isZero();
        assertThat(recorder.timeInHalfOpen.getAsLong()).isZero();
        assertThat(recorder.openedTotal).isZero();
    }

    @Test
    public void delegatingCollectorDoesNotRegisterListenerPerInvocation() throws Throwable {
        FakeTimeSource timeSource = new FakeTimeSource();
        CircuitBreaker<String> circuitBreaker = newCircuitBreaker(1);
        CapturingRecorder recorder = new CapturingRecorder();
        MeteredOperation operation = new CircuitBreakerOperation();

        // MetricsCollector -> Fallback -> CircuitBreaker -> Invocation
        Fallback<String> fallback = new Fallback<>(circuitBreaker, "test invocation",
                FallbackFunction.ignore(), ExceptionDecision.IGNORE);
        MockMetricsProvider provider = new MockMetricsProvider(recorder, operation);
        FaultToleranceStrategy<String> delegating = new DelegatingMetricsCollector<>(fallback, provider, operation);

        assertThat(circuitBreaker.stateChangeListenerCount()).isZero();

        for (int i = 0; i < 1000; i++) {
            io.smallrye.faulttolerance.core.FaultToleranceContext<String> ctx = sync(() -> "foobar");
            ctx.set(MeteredOperationMetadata.class, new MeteredOperationMetadata("mock", false));
            assertThat(delegating.apply(ctx).awaitBlocking()).isEqualTo("foobar");
        }

        // one cached MetricsCollector means one listener, regardless of the number of invocations
        assertThat(provider.counter).isEqualTo(1);
        assertThat(circuitBreaker.stateChangeListenerCount()).isEqualTo(1);
    }

    private static class MockMetricsProvider implements MetricsProvider {
        final MetricsRecorder recorder;
        final MeteredOperation operation;
        int counter;

        MockMetricsProvider(MetricsRecorder recorder, MeteredOperation operation) {
            this.recorder = recorder;
            this.operation = operation;
        }

        @Override
        public boolean isEnabled() {
            return true;
        }

        @Override
        public MetricsRecorder create(MeteredOperation operation) {
            counter++;
            return recorder;
        }
    }
}
