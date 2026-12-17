package edu.osdemo.miniqueue.sync;

import edu.osdemo.miniqueue.model.Message;

import java.time.Instant;

public record QueueEvent(Instant time, Type type, String threadName, Message message, String detail) {
    public enum Type {
        PRODUCED, WAIT_FULL, RESUMED_FULL, CONSUMED, WAIT_EMPTY, RESUMED_EMPTY, INVARIANT_CHECK
    }

    public QueueEvent(Type type, String threadName, Message message, String detail) {
        this(Instant.now(), type, threadName, message, detail);
    }
}
