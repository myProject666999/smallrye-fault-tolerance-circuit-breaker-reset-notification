package io.smallrye.faulttolerance.apiimpl;

import java.util.Collection;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import java.util.function.Predicate;

import io.smallrye.faulttolerance.api.CircuitBreakerMaintenance;
import io.smallrye.faulttolerance.api.CircuitBreakerState;
import io.smallrye.faulttolerance.core.circuit.breaker.CircuitBreaker;
import io.smallrye.faulttolerance.core.util.Callbacks;

public class BasicCircuitBreakerMaintenanceImpl implements CircuitBreakerMaintenance {
    private final Set<String> knownNames = ConcurrentHashMap.newKeySet();
    private final ConcurrentMap<String, CircuitBreaker<?>> registry = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, Collection<Consumer<CircuitBreakerState>>> stateChangeCallbacks = new ConcurrentHashMap<>();

    private final Predicate<String> circuitBreakerExists;

    public BasicCircuitBreakerMaintenanceImpl() {
        this.circuitBreakerExists = knownNames::contains;
    }

    protected BasicCircuitBreakerMaintenanceImpl(Predicate<String> additionalCircuitBreakerExists) {
        this.circuitBreakerExists = name -> additionalCircuitBreakerExists.test(name) || knownNames.contains(name);
    }

    public void registerName(String circuitBreakerName) {
        knownNames.add(circuitBreakerName);
    }

    public void register(String circuitBreakerName, CircuitBreaker<?> circuitBreaker) {
        knownNames.add(circuitBreakerName); // should not be necessary, just in case
        CircuitBreaker<?> previous = registry.putIfAbsent(circuitBreakerName, circuitBreaker);
        if (previous != null) {
            throw new IllegalStateException("Circuit breaker already exists: " + circuitBreakerName);
        }

        // a single invocation-independent listener per circuit breaker; it fans out to all
        // callbacks registered for the name, including callbacks registered later, and also
        // observes state changes triggered by reset() / resetAll()
        circuitBreaker.addStateChangeListener(event -> {
            CircuitBreakerState targetState = CircuitBreaker.toApiState(event.currentState());
            Collection<Consumer<CircuitBreakerState>> callbacks = stateChangeCallbacks.get(circuitBreakerName);
            if (callbacks != null) {
                for (Consumer<CircuitBreakerState> callback : callbacks) {
                    callback.accept(targetState);
                }
            }
        });
    }

    @Override
    public CircuitBreakerState currentState(String name) {
        if (!circuitBreakerExists.test(name)) {
            throw new IllegalArgumentException("Circuit breaker '" + name + "' doesn't exist");
        }

        CircuitBreaker<?> circuitBreaker = registry.get(name);
        if (circuitBreaker == null) {
            // if the circuit breaker wasn't instantiated yet, it's "closed" by definition
            return CircuitBreakerState.CLOSED;
        }

        return CircuitBreaker.toApiState(circuitBreaker.currentState());
    }

    @Override
    public void onStateChange(String name, Consumer<CircuitBreakerState> callback) {
        if (!circuitBreakerExists.test(name)) {
            throw new IllegalArgumentException("Circuit breaker '" + name + "' doesn't exist");
        }

        stateChangeCallbacks.computeIfAbsent(name, ignored -> new CopyOnWriteArrayList<>())
                .add(Callbacks.wrap(callback));
    }

    @Override
    public void reset(String name) {
        if (!circuitBreakerExists.test(name)) {
            throw new IllegalArgumentException("Circuit breaker '" + name + "' doesn't exist");
        }

        CircuitBreaker<?> circuitBreaker = registry.get(name);
        if (circuitBreaker != null) {
            // if the circuit breaker wasn't instantiated yet, "resetting it" is by definition a noop
            circuitBreaker.reset();
        }
    }

    @Override
    public void resetAll() {
        // circuit breakers that weren't instantiated yet don't have to be reset
        registry.values().forEach(CircuitBreaker::reset);
    }
}
