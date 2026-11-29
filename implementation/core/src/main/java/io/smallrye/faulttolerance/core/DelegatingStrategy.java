package io.smallrye.faulttolerance.core;

/**
 * A fault tolerance strategy that delegates all work to another fault tolerance strategy.
 * Used for walking a nested strategy chain from an outer strategy inwards.
 */
public interface DelegatingStrategy {
    FaultToleranceStrategy<?> delegate();
}
