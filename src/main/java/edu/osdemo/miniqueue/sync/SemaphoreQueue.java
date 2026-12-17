package edu.osdemo.miniqueue.sync;

import edu.osdemo.miniqueue.model.Message;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.concurrent.Semaphore;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

public final class SemaphoreQueue implements MessageQueueEngine {
    private final int capacity;
    private final ArrayDeque<Message> buffer = new ArrayDeque<>();
    private final Semaphore emptySlots;
    private final Semaphore fullSlots = new Semaphore(0, true);
    private final ReentrantLock mutex = new ReentrantLock(true);
    private volatile Consumer<QueueEvent> listener = event -> { };
    private long produced;
    private long consumed;

    public SemaphoreQueue(int capacity) {
        if (capacity < 1 || capacity > 10) {
            throw new IllegalArgumentException("Capacity must be between 1 and 10");
        }
        this.capacity = capacity;
        this.emptySlots = new Semaphore(capacity, true);
    }

    @Override
    public void put(Message message, String producerName) throws InterruptedException {
        boolean waited = !emptySlots.tryAcquire();
        if (waited) {
            emit(new QueueEvent(QueueEvent.Type.WAIT_FULL, producerName, null,
                    "Producer waiting for an empty-slot permit."));
            emptySlots.acquire();
            emit(new QueueEvent(QueueEvent.Type.RESUMED_FULL, producerName, null,
                    "An empty-slot permit became available."));
        }
        mutex.lock();
        try {
            buffer.addLast(message);
            produced++;
            emitInvariant(producerName);
            emit(new QueueEvent(QueueEvent.Type.PRODUCED, producerName, message,
                    "Enqueued at the tail; FIFO order preserved."));
        } catch (RuntimeException exception) {
            emptySlots.release();
            throw exception;
        } finally {
            mutex.unlock();
        }
        fullSlots.release();
    }

    @Override
    public Message take(String consumerName) throws InterruptedException {
        boolean waited = !fullSlots.tryAcquire();
        if (waited) {
            emit(new QueueEvent(QueueEvent.Type.WAIT_EMPTY, consumerName, null,
                    "Consumer waiting for a full-slot permit."));
            fullSlots.acquire();
            emit(new QueueEvent(QueueEvent.Type.RESUMED_EMPTY, consumerName, null,
                    "A full-slot permit became available."));
        }
        mutex.lock();
        try {
            Message message = buffer.removeFirst();
            consumed++;
            emptySlots.release();
            emitInvariant(consumerName);
            emit(new QueueEvent(QueueEvent.Type.CONSUMED, consumerName, message,
                    "Dequeued from the head; FIFO order preserved."));
            return message;
        } catch (RuntimeException exception) {
            fullSlots.release();
            throw exception;
        } finally {
            mutex.unlock();
        }
    }

    @Override
    public QueueSnapshot snapshot() {
        mutex.lock();
        try {
            return new QueueSnapshot(capacity, new ArrayList<>(buffer), produced, consumed);
        } finally {
            mutex.unlock();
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
