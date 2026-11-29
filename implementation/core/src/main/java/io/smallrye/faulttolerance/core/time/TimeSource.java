package io.smallrye.faulttolerance.core.time;

/**
 * A source of current time, in nanoseconds. Only useful for injecting a fake time source in tests;
 * production code uses {@link #SYSTEM}.
 */
public interface TimeSource {
    /**
     * Returns the current value of the running JVM's high-resolution time source, in nanoseconds.
     * The semantics are the same as {@link System#nanoTime()}.
     */
    long nanoTime();

    TimeSource SYSTEM = System::nanoTime;
}
