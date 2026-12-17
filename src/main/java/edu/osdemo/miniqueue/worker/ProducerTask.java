package edu.osdemo.miniqueue.worker;

import edu.osdemo.miniqueue.model.Message;
import edu.osdemo.miniqueue.sync.MessageQueueEngine;

import java.time.Instant;
import java.util.concurrent.atomic.AtomicLong;

public final class ProducerTask implements Runnable {
    private final WorkerState state;
    private final MessageQueueEngine queue;
    private final AtomicLong messageIds;
    private final int delayMillis;
    private final boolean repeat;
    private final Runnable beforeOperation;

    public ProducerTask(WorkerState state, MessageQueueEngine queue, AtomicLong messageIds,
                        int delayMillis, boolean repeat, Runnable beforeOperation) {
        this.state = state;
        this.queue = queue;
        this.messageIds = messageIds;
        this.delayMillis = delayMillis;
        this.repeat = repeat;
        this.beforeOperation = beforeOperation;
    }

    @Override
    public void run() {
        try {
            do {
                beforeOperation.run();
                if (Thread.currentThread().isInterrupted()) {
                    break;
                }
                state.setStatus("PRODUCING");
                long id = messageIds.incrementAndGet();
                queue.put(new Message(id, state.name(), "Payload #" + id, Instant.now()), state.name());
                state.incrementItemCount();
                if (!repeat) {
                    break;
                }
                Thread.sleep(delayMillis);
            } while (!Thread.currentThread().isInterrupted());
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        } finally {
            state.setStatus("STOPPED");
        }
    }
}
