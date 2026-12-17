package edu.osdemo.miniqueue.sync;

import edu.osdemo.miniqueue.model.Message;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

public final class LockConditionQueue implements MessageQueueEngine {
    private final int capacity;
    private final ArrayDeque<Message> buffer = new ArrayDeque<>();
    private final ReentrantLock lock = new ReentrantLock(true);
    private final Condition notFull = lock.newCondition();
    private final Condition notEmpty = lock.newCondition();
    private volatile Consumer<QueueEvent> listener = event -> { };
    private long produced;
    private long consumed;

    public LockConditionQueue(int capacity) {
        if (capacity < 1 || capacity > 10) {
            throw new IllegalArgumentException("Capacity must be between 1 and 10");
        }
        this.capacity = capacity;
    }

    @Override
    public void put(Message message, String producerName) throws InterruptedException {
        boolean waited = false;
        lock.lockInterruptibly();
        try {
            while (buffer.size() == capacity) {
                if (!waited) {
                    emit(new QueueEvent(QueueEvent.Type.WAIT_FULL, producerName, null,
                            "Producer waiting: all " + capacity + " slots are occupied."));
                    waited = true;
                }
                notFull.await();
            }
            if (waited) {
                emit(new QueueEvent(QueueEvent.Type.RESUMED_FULL, producerName, null,
                        "A consumer freed a slot."));
            }
            buffer.addLast(message);
            produced++;
            notEmpty.signal();
            emitInvariant(producerName);
            emit(new QueueEvent(QueueEvent.Type.PRODUCED, producerName, message,
                    "Enqueued at the tail; FIFO order preserved."));
        } finally {
            lock.unlock();
        }
    }

    @Override
    public Message take(String consumerName) throws InterruptedException {
        boolean waited = false;
        lock.lockInterruptibly();
        try {
            while (buffer.isEmpty()) {
                if (!waited) {
                    emit(new QueueEvent(QueueEvent.Type.WAIT_EMPTY, consumerName, null,
                            "Consumer waiting: queue contains no messages."));
                    waited = true;
                }
                notEmpty.await();
            }
            if (waited) {
                emit(new QueueEvent(QueueEvent.Type.RESUMED_EMPTY, consumerName, null,
                        "A producer added a message."));
            }
            Message message = buffer.removeFirst();
            consumed++;
            notFull.signal();
            emitInvariant(consumerName);
            emit(new QueueEvent(QueueEvent.Type.CONSUMED, consumerName, message,
                    "Dequeued from the head; FIFO order preserved."));
            return message;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public QueueSnapshot snapshot() {
        lock.lock();
        try {
            return new QueueSnapshot(capacity, new ArrayList<>(buffer), produced, consumed);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void setEventListener(Consumer<QueueEvent> listener) {
        this.listener = listener == null ? event -> { } : listener;
    }

    private void emitInvariant(String actor) {
        boolean valid = produced == consumed + buffer.size();
        emit(new QueueEvent(QueueEvent.Type.INVARIANT_CHECK, actor, null,
                "produced=" + produced + ", consumed=" + consumed + ", inQueue="
                        + buffer.size() + ", valid=" + valid));
        if (!valid) {
            throw new IllegalStateException("Producer-consumer queue invariant violated");
        }
    }

    private void emit(QueueEvent event) {
        listener.accept(event);
    }
}
