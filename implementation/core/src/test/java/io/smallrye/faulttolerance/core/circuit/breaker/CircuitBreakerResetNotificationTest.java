package io.smallrye.faulttolerance.core.circuit.breaker;

import static io.smallrye.faulttolerance.core.FaultToleranceContextUtil.sync;
import static io.smallrye.faulttolerance.core.Invocation.invocation;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import io.smallrye.faulttolerance.core.stopwatch.TestStopwatch;
import io.smallrye.faulttolerance.core.timer.TestTimer;
import io.smallrye.faulttolerance.core.util.SetBasedExceptionDecision;
import io.smallrye.faulttolerance.core.util.SetOfThrowables;
import io.smallrye.faulttolerance.core.util.TestException;

public class CircuitBreakerResetNotificationTest {
    private static final SetOfThrowables testException = SetOfThrowables.create(TestException.class);

    private static CircuitBreaker<String> newCircuitBreaker(long delayInMillis, int requestVolumeThreshold,
            double failureRatio, int successThreshold, TestStopwatch stopwatch, TestTimer timer) {
        return new CircuitBreaker<>(invocation(), "test invocation",
                new SetBasedExceptionDecision(testException, SetOfThrowables.EMPTY, false),
                delayInMillis, requestVolumeThreshold, failureRatio, successThreshold, stopwatch, timer);
    }

    private static void failOnce(CircuitBreaker<?> cb) {
        assertThatThrownBy(cb.apply(sync(TestException::doThrow))::awaitBlocking)
                .isExactlyInstanceOf(TestException.class);
    }

    @Test
    public void resetFromOpenNotifiesClosed() {
        TestStopwatch stopwatch = new TestStopwatch();
        TestTimer timer = new TestTimer();
        CircuitBreaker<String> cb = newCircuitBreaker(1000, 1, 1.0, 1, stopwatch, timer);

        List<CircuitBreaker.StateChange> events = new ArrayList<>();
        CircuitBreaker.StateSnapshot snapshot = cb.addStateChangeListener(events::add);
        assertThat(snapshot.sequence()).isZero();
        assertThat(snapshot.currentState()).isEqualTo(CircuitBreaker.STATE_CLOSED);

        failOnce(cb);
        assertThat(cb.currentState()).isEqualTo(CircuitBreaker.STATE_OPEN);

        cb.reset();
        assertThat(cb.currentState()).isEqualTo(CircuitBreaker.STATE_CLOSED);

        assertThat(events).hasSize(2);
        assertThat(events.get(0).sequence()).isEqualTo(1);
        assertThat(events.get(0).previousState()).isEqualTo(CircuitBreaker.STATE_CLOSED);
        assertThat(events.get(0).currentState()).isEqualTo(CircuitBreaker.STATE_OPEN);
        assertThat(events.get(1).sequence()).isEqualTo(2);
        assertThat(events.get(1).previousState()).isEqualTo(CircuitBreaker.STATE_OPEN);
        assertThat(events.get(1).currentState()).isEqualTo(CircuitBreaker.STATE_CLOSED);
    }

    @Test
    public void resetFromHalfOpenReportsHalfOpenAsPreviousState() throws Throwable {
        TestStopwatch stopwatch = new TestStopwatch();
        TestTimer timer = new TestTimer();
        // success threshold 2, so a single successful probe leaves the breaker in half-open
        CircuitBreaker<String> cb = newCircuitBreaker(1000, 1, 1.0, 2, stopwatch, timer);

        List<CircuitBreaker.StateChange> events = new ArrayList<>();
        cb.addStateChangeListener(events::add);

        failOnce(cb);
        assertThat(cb.currentState()).isEqualTo(CircuitBreaker.STATE_OPEN);

        stopwatch.setCurrentValue(1500);
        assertThat(cb.apply(sync(() -> "foobar")).awaitBlocking()).isEqualTo("foobar");
        assertThat(cb.currentState()).isEqualTo(CircuitBreaker.STATE_HALF_OPEN);

        cb.reset();
        assertThat(cb.currentState()).isEqualTo(CircuitBreaker.STATE_CLOSED);

        assertThat(events).hasSize(3);
        CircuitBreaker.StateChange resetEvent = events.get(2);
        assertThat(resetEvent.previousState()).isEqualTo(CircuitBreaker.STATE_HALF_OPEN);
        assertThat(resetEvent.currentState()).isEqualTo(CircuitBreaker.STATE_CLOSED);
    }

    @Test
    public void repeatedResetWhileClosedDoesNotNotifyButRefreshesRollingWindow() {
        TestStopwatch stopwatch = new TestStopwatch();
        TestTimer timer = new TestTimer();
        // 2 failures required to open
        CircuitBreaker<String> cb = newCircuitBreaker(1000, 2, 1.0, 1, stopwatch, timer);

        List<CircuitBreaker.StateChange> events = new ArrayList<>();
        cb.addStateChangeListener(events::add);

        failOnce(cb);
        assertThat(cb.currentState()).isEqualTo(CircuitBreaker.STATE_CLOSED);

        // reset while closed must not produce a notification
        assertThatCode(cb::reset).doesNotThrowAnyException();
        cb.reset();
        assertThat(events).isEmpty();

        // the rolling window was refreshed, so one failure is not enough to open
        failOnce(cb);
        assertThat(cb.currentState()).isEqualTo(CircuitBreaker.STATE_CLOSED);

        // the second failure in the fresh window opens the breaker
        failOnce(cb);
        assertThat(cb.currentState()).isEqualTo(CircuitBreaker.STATE_OPEN);
        assertThat(events).hasSize(1);
        assertThat(events.get(0).currentState()).isEqualTo(CircuitBreaker.STATE_OPEN);
    }

    @Test
    public void failingListenerDoesNotAffectOtherListenersOrReset() {
        TestStopwatch stopwatch = new TestStopwatch();
        TestTimer timer = new TestTimer();
        CircuitBreaker<String> cb = newCircuitBreaker(1000, 1, 1.0, 1, stopwatch, timer);

        List<CircuitBreaker.StateChange> goodEvents = new ArrayList<>();
        cb.addStateChangeListener(event -> {
            throw new RuntimeException("boom");
        });
        cb.addStateChangeListener(goodEvents::add);

        assertThatCode(() -> {
            failOnce(cb);
            cb.reset();
        }).doesNotThrowAnyException();

        assertThat(goodEvents).hasSize(2);
        assertThat(goodEvents.get(1).currentState()).isEqualTo(CircuitBreaker.STATE_CLOSED);
    }

    @Test
    public void staleHalfOpenTimerTaskAfterResetDoesNotNotify() {
        TestStopwatch stopwatch = new TestStopwatch();
        TestTimer timer = new TestTimer();
        CircuitBreaker<String> cb = newCircuitBreaker(1000, 1, 1.0, 1, stopwatch, timer);

        List<CircuitBreaker.StateChange> events = new ArrayList<>();
        cb.addStateChangeListener(events::add);

        failOnce(cb);
        assertThat(cb.currentState()).isEqualTo(CircuitBreaker.STATE_OPEN);
        assertThat(timer.hasScheduledTasks()).isTrue();

        cb.reset();
        assertThat(cb.currentState()).isEqualTo(CircuitBreaker.STATE_CLOSED);

        // the timer task scheduled by the old open state loses the CAS and must not produce
        // a half-open notification after the reset
        timer.executeSynchronously(timer.nextScheduledTask());
        assertThat(cb.currentState()).isEqualTo(CircuitBreaker.STATE_CLOSED);
        assertThat(events).hasSize(2);
        assertThat(events).extracting(CircuitBreaker.StateChange::currentState)
                .containsExactly(CircuitBreaker.STATE_OPEN, CircuitBreaker.STATE_CLOSED);
    }

    @Test
    public void resetInterleavedWithTransitionConvergesToLatestState() throws InterruptedException {
        TestStopwatch stopwatch = new TestStopwatch();
        TestTimer timer = new TestTimer();
        CircuitBreaker<String> cb = newCircuitBreaker(1000, 1, 1.0, 1, stopwatch, timer);

        CountDownLatch listenerEntered = new CountDownLatch(1);
        CountDownLatch mayProceed = new CountDownLatch(1);
        List<CircuitBreaker.StateChange> firstListenerEvents = new CopyOnWriteArrayList<>();
        List<CircuitBreaker.StateChange> secondListenerEvents = new CopyOnWriteArrayList<>();

        // the first listener blocks while delivering the CLOSED notification from reset
        cb.addStateChangeListener(event -> {
            firstListenerEvents.add(event);
            if (event.currentState() == CircuitBreaker.STATE_CLOSED
                    && event.previousState() == CircuitBreaker.STATE_OPEN) {
                listenerEntered.countDown();
                try {
                    mayProceed.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
            }
        });
        cb.addStateChangeListener(secondListenerEvents::add);

        // move to open first
        failOnce(cb);
        assertThat(cb.currentState()).isEqualTo(CircuitBreaker.STATE_OPEN);

        AtomicReference<Throwable> resetFailure = new AtomicReference<>();
        Thread resetThread = new Thread(() -> {
            try {
                cb.reset();
            } catch (Throwable t) {
                resetFailure.set(t);
            }
        });

        AtomicReference<Throwable> invocationFailure = new AtomicReference<>();
        Thread invocationThread = new Thread(() -> {
            try {
                failOnce(cb);
            } catch (Throwable t) {
                invocationFailure.set(t);
            }
        });

        resetThread.start();
        assertThat(listenerEntered.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();

        // while the reset notification is in flight, a failing invocation moves the freshly
        // closed breaker back to open; its OPEN notification is queued behind the reset one
        invocationThread.start();
        Thread.sleep(100);
        assertThat(cb.currentState()).isEqualTo(CircuitBreaker.STATE_OPEN);

        mayProceed.countDown();
        resetThread.join(5000);
        invocationThread.join(5000);
        assertThat(resetThread.isAlive()).isFalse();
        assertThat(invocationThread.isAlive()).isFalse();
        assertThat(resetFailure).hasValue(null);
        assertThat(invocationFailure).hasValue(null);

        assertThat(cb.currentState()).isEqualTo(CircuitBreaker.STATE_OPEN);

        // every listener ends with OPEN and sees a strictly increasing sequence
        for (List<CircuitBreaker.StateChange> listenerEvents : List.of(firstListenerEvents, secondListenerEvents)) {
            assertThat(listenerEvents).last().extracting(CircuitBreaker.StateChange::currentState)
                    .isEqualTo(CircuitBreaker.STATE_OPEN);
            long previousSequence = 0;
            for (CircuitBreaker.StateChange event : listenerEvents) {
                assertThat(event.sequence()).isGreaterThan(previousSequence);
                previousSequence = event.sequence();
            }
        }
    }

    @Test
    public void snapshotAndSubsequentEventsShareMonotonicSequence() {
        TestStopwatch stopwatch = new TestStopwatch();
        TestTimer timer = new TestTimer();
        CircuitBreaker<String> cb = newCircuitBreaker(1000, 1, 1.0, 1, stopwatch, timer);

        List<CircuitBreaker.StateChange> firstEvents = new ArrayList<>();
        CircuitBreaker.StateSnapshot firstSnapshot = cb.addStateChangeListener(firstEvents::add);
        assertThat(firstSnapshot.sequence()).isZero();

        failOnce(cb);
        assertThat(firstEvents).hasSize(1);
        assertThat(firstEvents.get(0).sequence()).isEqualTo(1);

        // a listener registered later only sees events with a sequence greater than its snapshot
        List<CircuitBreaker.StateChange> secondEvents = new ArrayList<>();
        CircuitBreaker.StateSnapshot secondSnapshot = cb.addStateChangeListener(secondEvents::add);
        assertThat(secondSnapshot.sequence()).isEqualTo(1);
        assertThat(secondSnapshot.currentState()).isEqualTo(CircuitBreaker.STATE_OPEN);
        assertThat(secondEvents).isEmpty();

        cb.reset();
        assertThat(secondEvents).hasSize(1);
        assertThat(secondEvents.get(0).sequence()).isGreaterThan(secondSnapshot.sequence());
        assertThat(secondEvents.get(0).currentState()).isEqualTo(CircuitBreaker.STATE_CLOSED);
    }
}
