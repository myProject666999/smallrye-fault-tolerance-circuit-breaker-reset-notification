package io.smallrye.faulttolerance.core.metrics;

import static io.smallrye.faulttolerance.core.metrics.MetricsLogger.LOG;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import io.smallrye.faulttolerance.api.CircuitBreakerState;
import io.smallrye.faulttolerance.core.Completer;
import io.smallrye.faulttolerance.core.DelegatingStrategy;
import io.smallrye.faulttolerance.core.FaultToleranceContext;
import io.smallrye.faulttolerance.core.FaultToleranceStrategy;
import io.smallrye.faulttolerance.core.Future;
import io.smallrye.faulttolerance.core.bulkhead.BulkheadEvents;
import io.smallrye.faulttolerance.core.circuit.breaker.CircuitBreaker;
import io.smallrye.faulttolerance.core.circuit.breaker.CircuitBreakerEvents;
import io.smallrye.faulttolerance.core.fallback.FallbackEvents;
import io.smallrye.faulttolerance.core.rate.limit.RateLimitEvents;
import io.smallrye.faulttolerance.core.retry.RetryEvents;
import io.smallrye.faulttolerance.core.time.TimeSource;
import io.smallrye.faulttolerance.core.timeout.TimeoutEvents;

public class MetricsCollector<V> implements FaultToleranceStrategy<V> {
    private final FaultToleranceStrategy<V> delegate;
    private final MetricsRecorder metrics;
    private final boolean mayBeAsync;
    private final boolean hasBulkhead;
    private final boolean hasCircuitBreaker;
    private final boolean hasRateLimit;
    private final boolean hasRetry;
    private final boolean hasTimeout;
    private final TimeSource timeSource;

    // per-invocation metric values are stored in local variables in the `registerMetrics` method
    // shared metric values (for stateful fault tolerance strategies) are stored in fields below

    // circuit breaker

    private volatile CircuitBreakerTimes cbTimes;
    // last accepted state change sequence; events with a lower or equal sequence are discarded
    private long lastObservedStateChangeSequence;

    // bulkhead

    private final AtomicLong runningExecutions = new AtomicLong();
    private final AtomicLong waitingExecutions = new AtomicLong();

    public MetricsCollector(FaultToleranceStrategy<V> delegate, MetricsRecorder metrics, MeteredOperation operation) {
        this(delegate, metrics, operation, TimeSource.SYSTEM);
    }

    public MetricsCollector(FaultToleranceStrategy<V> delegate, MetricsRecorder metrics, MeteredOperation operation,
            TimeSource timeSource) {
        this.delegate = delegate;
        this.metrics = metrics;
        this.mayBeAsync = operation.mayBeAsynchronous();
        this.hasBulkhead = operation.hasBulkhead();
        this.hasCircuitBreaker = operation.hasCircuitBreaker();
        this.hasRateLimit = operation.hasRateLimit();
        this.hasRetry = operation.hasRetry();
        this.hasTimeout = operation.hasTimeout();
        this.timeSource = checkNotNullTimeSource(timeSource);

        this.cbTimes = new CircuitBreakerTimes(CircuitBreakerState.CLOSED,
                this.timeSource.nanoTime(), 0, 0, 0);

        if (hasCircuitBreaker) {
            // The circuit breaker is an invocation-independent source of state changes.
            // It is located by walking the strategy chain inwards; between this collector
            // and the circuit breaker, there can only be a Fallback and/or a Retry, both of
            // which implement DelegatingStrategy. This ordering invariant must be preserved
            // by all strategy chain builders. The circuit breaker may also be absent when
            // fault tolerance (or just the circuit breaker) is disabled through configuration,
            // in which case circuit breaker metrics simply stay at their defaults.
            CircuitBreaker<?> circuitBreaker = findCircuitBreaker(this.delegate);
            if (circuitBreaker != null) {
                CircuitBreaker.StateSnapshot snapshot = circuitBreaker
                        .addStateChangeListener(this::onCircuitBreakerStateChange);
                this.lastObservedStateChangeSequence = snapshot.sequence();
                CircuitBreakerState initialState = CircuitBreaker.toApiState(snapshot.currentState());
                this.cbTimes = new CircuitBreakerTimes(initialState,
                        this.timeSource.nanoTime(), 0, 0, 0);
            }

            metrics.registerCircuitBreakerIsClosed(() -> cbTimes.currentState == CircuitBreakerState.CLOSED);
            metrics.registerCircuitBreakerIsOpen(() -> cbTimes.currentState == CircuitBreakerState.OPEN);
            metrics.registerCircuitBreakerIsHalfOpen(() -> cbTimes.currentState == CircuitBreakerState.HALF_OPEN);

            metrics.registerCircuitBreakerTimeSpentInClosed(
                    () -> cbTimes.timeInState(CircuitBreakerState.CLOSED, timeSource.nanoTime()));
            metrics.registerCircuitBreakerTimeSpentInOpen(
                    () -> cbTimes.timeInState(CircuitBreakerState.OPEN, timeSource.nanoTime()));
            metrics.registerCircuitBreakerTimeSpentInHalfOpen(
                    () -> cbTimes.timeInState(CircuitBreakerState.HALF_OPEN, timeSource.nanoTime()));
        }

        if (hasBulkhead) {
            metrics.registerBulkheadExecutionsRunning(runningExecutions::get);
            if (mayBeAsync) {
                metrics.registerBulkheadExecutionsWaiting(waitingExecutions::get);
            }
        }
    }

    private static TimeSource checkNotNullTimeSource(TimeSource timeSource) {
        if (timeSource == null) {
            throw new IllegalArgumentException("Time source must be set");
        }
        return timeSource;
    }

    private static CircuitBreaker<?> findCircuitBreaker(FaultToleranceStrategy<?> strategy) {
        FaultToleranceStrategy<?> current = strategy;
        while (!(current instanceof CircuitBreaker)) {
            if (current instanceof DelegatingStrategy delegating) {
                current = delegating.delegate();
            } else {
                // no circuit breaker in the strategy chain (e.g. circuit breaker disabled through config)
                return null;
            }
        }
        return (CircuitBreaker<?>) current;
    }

    @Override
    public Future<V> apply(FaultToleranceContext<V> ctx) {
        LOG.trace("MetricsCollector started");
        try {
            registerMetrics(ctx);

            Completer<V> result = Completer.create();

            Future<V> originalResult;
            try {
                originalResult = delegate.apply(ctx);
            } catch (Exception e) {
                originalResult = Future.ofError(e);
            }

            originalResult.then((value, error) -> {
                if (error == null) {
                    ctx.fireEvent(GeneralMetricsEvents.ExecutionFinished.VALUE_RETURNED);
                    result.complete(value);
                } else {
                    ctx.fireEvent(GeneralMetricsEvents.ExecutionFinished.EXCEPTION_THROWN);
                    result.completeWithError(error);
                }
            });

            return result.future();
        } finally {
            LOG.trace("MetricsCollector finished");
        }
    }

    private void registerMetrics(FaultToleranceContext<V> ctx) {
        long start = System.nanoTime();

        // general + fallback

        AtomicBoolean fallbackDefined = new AtomicBoolean(false);
        AtomicBoolean fallbackApplied = new AtomicBoolean(false);
        ctx.registerEventHandler(FallbackEvents.Defined.class, ignored -> fallbackDefined.set(true));
        ctx.registerEventHandler(FallbackEvents.Applied.class, ignored -> fallbackApplied.set(true));

        ctx.registerEventHandler(GeneralMetricsEvents.ExecutionFinished.class,
                event -> metrics.executionFinished(event.succeeded, fallbackDefined.get(), fallbackApplied.get(),
                        System.nanoTime() - start));

        // retry

        if (hasRetry) {
            AtomicBoolean retried = new AtomicBoolean(false);
            ctx.registerEventHandler(RetryEvents.Retried.class, ignored -> {
                metrics.retryAttempted();
                retried.set(true);
            });
            ctx.registerEventHandler(RetryEvents.Finished.class, event -> {
                if (RetryEvents.Result.VALUE_RETURNED == event.result) {
                    metrics.retryValueReturned(retried.get());
                } else if (RetryEvents.Result.EXCEPTION_NOT_RETRYABLE == event.result) {
                    metrics.retryExceptionNotRetryable(retried.get());
                } else if (RetryEvents.Result.MAX_RETRIES_REACHED == event.result) {
                    metrics.retryMaxRetriesReached(retried.get());
                } else if (RetryEvents.Result.MAX_DURATION_REACHED == event.result) {
                    metrics.retryMaxDurationReached(retried.get());
                }
            });
        }

        // timeout

        if (hasTimeout) {
            AtomicLong timeoutStart = new AtomicLong();
            ctx.registerEventHandler(TimeoutEvents.Started.class,
                    ignored -> timeoutStart.set(System.nanoTime()));
            ctx.registerEventHandler(TimeoutEvents.Finished.class,
                    event -> metrics.timeoutFinished(event.timedOut, System.nanoTime() - timeoutStart.get()));
        }

        // circuit breaker

        if (hasCircuitBreaker) {
            ctx.registerEventHandler(CircuitBreakerEvents.Finished.class,
                    event -> metrics.circuitBreakerFinished(event.result));
        }

        // bulkhead

        if (hasBulkhead) {
            AtomicLong runningStart = new AtomicLong();
            ctx.registerEventHandler(BulkheadEvents.DecisionMade.class, event -> metrics.bulkheadDecisionMade(event.accepted));
            ctx.registerEventHandler(BulkheadEvents.StartedRunning.class, ignored -> {
                runningExecutions.incrementAndGet();
                runningStart.set(System.nanoTime());
            });
            ctx.registerEventHandler(BulkheadEvents.FinishedRunning.class, ignored -> {
                runningExecutions.decrementAndGet();
                metrics.updateBulkheadRunningDuration(System.nanoTime() - runningStart.get());
            });

            if (mayBeAsync) {
                AtomicLong waitingStart = new AtomicLong();
                ctx.registerEventHandler(BulkheadEvents.StartedWaiting.class, ignored -> {
                    waitingExecutions.incrementAndGet();
                    waitingStart.set(System.nanoTime());
                });
                ctx.registerEventHandler(BulkheadEvents.FinishedWaiting.class, ignored -> {
                    waitingExecutions.decrementAndGet();
                    metrics.updateBulkheadWaitingDuration(System.nanoTime() - waitingStart.get());
                });
            }
        }

        // rate limit

        if (hasRateLimit) {
            ctx.registerEventHandler(RateLimitEvents.DecisionMade.class,
                    event -> metrics.rateLimitDecisionMade(event.permitted));
        }
    }

    // invocation-independent circuit breaker state change listener;
    // the circuit breaker serializes notifications, this synchronized method is only
    // defensive and also guards the monotonic sequence check
    private synchronized void onCircuitBreakerStateChange(CircuitBreaker.StateChange event) {
        if (event.sequence() <= lastObservedStateChangeSequence) {
            // discard a stale notification
            return;
        }
        lastObservedStateChangeSequence = event.sequence();

        CircuitBreakerTimes current = cbTimes;
        long now = timeSource.nanoTime();
        long elapsed = now - current.currentStateStart;

        // attribute the elapsed time to the REAL previous state
        long closedTime = current.closedTime;
        long openTime = current.openTime;
        long halfOpenTime = current.halfOpenTime;
        switch (event.previousState()) {
            case CircuitBreaker.STATE_CLOSED -> closedTime += elapsed;
            case CircuitBreaker.STATE_OPEN -> openTime += elapsed;
            case CircuitBreaker.STATE_HALF_OPEN -> halfOpenTime += elapsed;
            default -> throw new IllegalStateException("Unknown circuit breaker state " + event.previousState());
        }

        CircuitBreakerState newState = CircuitBreaker.toApiState(event.currentState());
        cbTimes = new CircuitBreakerTimes(newState, now, closedTime, openTime, halfOpenTime);

        if (newState == CircuitBreakerState.OPEN) {
            metrics.circuitBreakerMovedToOpen();
        }
    }

    private record CircuitBreakerTimes(CircuitBreakerState currentState,
            long currentStateStart,
            long closedTime,
            long openTime,
            long halfOpenTime) {
        long timeInState(CircuitBreakerState measuredState, long now) {
            long accumulated = switch (measuredState) {
                case CLOSED -> closedTime;
                case OPEN -> openTime;
                case HALF_OPEN -> halfOpenTime;
            };
            return currentState == measuredState
                    ? accumulated + (now - currentStateStart)
                    : accumulated;
        }
    }
}
