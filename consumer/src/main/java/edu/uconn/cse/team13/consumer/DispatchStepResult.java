package edu.uconn.cse.team13.consumer;

/** Outcome of one consumer dispatch attempt. */
public enum DispatchStepResult {
    /** Concurrent running-job limit reached; did not read from the queue. */
    WAITING_FOR_CAPACITY,
    /** Blocking read returned no message. */
    IDLE,
    /** Scheduler create + DISPATCHED persistence + ack all succeeded. */
    DISPATCHED,
    /**
     * Broker entry could not be decoded or failed validation. It was published to the dead-letter
     * stream, its job (if any) was marked {@code DEAD_LETTERED}, and it was acknowledged.
     */
    QUARANTINED,
    /**
     * Broker entry was invalid but quarantining it failed (dead-letter publish or MySQL update);
     * left unacked so it is not lost. Every quarantine step is idempotent, so a retry is safe.
     */
    INVALID_MESSAGE,
    /** Schedule or state persistence failed; left unacked. */
    DISPATCH_FAILED
}
