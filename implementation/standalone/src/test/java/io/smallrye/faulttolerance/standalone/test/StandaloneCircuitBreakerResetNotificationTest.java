package io.smallrye.faulttolerance.standalone.test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.smallrye.faulttolerance.api.CircuitBreakerMaintenance;
import io.smallrye.faulttolerance.api.CircuitBreakerState;
import io.smallrye.faulttolerance.api.TypedGuard;
import io.smallrye.faulttolerance.core.util.TestException;

public class StandaloneCircuitBreakerResetNotificationTest {
    @BeforeEach
    public void setUp() {
        CircuitBreakerMaintenance.get().resetAll();
    }

    @Test
    public void resetNotifiesAllObserversWithClosed() throws Exception {
        List<CircuitBreakerState> maintenanceStates = new CopyOnWriteArrayList<>();
        List<CircuitBreakerState> builderStates = new CopyOnWriteArrayList<>();

        Callable<String> guarded = TypedGuard.create(String.class)
                .withCircuitBreaker()
                .requestVolumeThreshold(1)
                .failureRatio(1.0)
                .name("reset-notification-cb")
                .onStateChange(builderStates::add)
                .done()
                .build()
                .adaptCallable(this::failingAction);

        CircuitBreakerMaintenance maintenance = CircuitBreakerMaintenance.get();
        maintenance.onStateChange("reset-notification-cb", maintenanceStates::add);

        // closed -> open
        assertThatCode(guarded::call).isExactlyInstanceOf(TestException.class);
        assertThat(maintenance.currentState("reset-notification-cb")).isEqualTo(CircuitBreakerState.OPEN);

        // open -> closed via reset, visible to both the maintenance callback and the builder callback
        maintenance.reset("reset-notification-cb");
        assertThat(maintenance.currentState("reset-notification-cb")).isEqualTo(CircuitBreakerState.CLOSED);

        assertThat(maintenanceStates).containsExactly(CircuitBreakerState.OPEN, CircuitBreakerState.CLOSED);
        assertThat(builderStates).containsExactly(CircuitBreakerState.OPEN, CircuitBreakerState.CLOSED);

        // a second reset while closed produces no notification
        maintenance.reset("reset-notification-cb");
        maintenance.resetAll();
        assertThat(maintenanceStates).containsExactly(CircuitBreakerState.OPEN, CircuitBreakerState.CLOSED);
        assertThat(builderStates).containsExactly(CircuitBreakerState.OPEN, CircuitBreakerState.CLOSED);
    }

    @Test
    public void lateRegisteredCallbackSeesResetAndSubsequentTransitions() throws Exception {
        Callable<String> guarded = TypedGuard.create(String.class)
                .withCircuitBreaker()
                .requestVolumeThreshold(1)
                .failureRatio(1.0)
                .name("late-callback-cb")
                .done()
                .build()
                .adaptCallable(this::failingAction);

        CircuitBreakerMaintenance maintenance = CircuitBreakerMaintenance.get();

        assertThatCode(guarded::call).isExactlyInstanceOf(TestException.class);
        assertThat(maintenance.currentState("late-callback-cb")).isEqualTo(CircuitBreakerState.OPEN);

        // registered after the open transition, it must still observe the reset and later transitions
        List<CircuitBreakerState> states = new CopyOnWriteArrayList<>();
        maintenance.onStateChange("late-callback-cb", states::add);

        maintenance.reset("late-callback-cb");
        assertThat(states).containsExactly(CircuitBreakerState.CLOSED);

        assertThatCode(guarded::call).isExactlyInstanceOf(TestException.class);
        assertThat(states).containsExactly(CircuitBreakerState.CLOSED, CircuitBreakerState.OPEN);
    }

    public String failingAction() throws TestException {
        throw new TestException();
    }
}
