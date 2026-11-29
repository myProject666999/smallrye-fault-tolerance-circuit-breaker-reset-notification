package io.smallrye.faulttolerance.core.circuit.breaker;

import io.smallrye.faulttolerance.core.FaultToleranceEvent;

public class CircuitBreakerEvents {
    public enum Result {
        SUCCESS,
        FAILURE,
        PREVENTED,
    }

    public enum Finished implements FaultToleranceEvent {
        SUCCESS(Result.SUCCESS),
        FAILURE(Result.FAILURE),
        PREVENTED(Result.PREVENTED),
        ;

        public final Result result;

        Finished(Result result) {
            this.result = result;
        }
    }
}
