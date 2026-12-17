package edu.osdemo.miniqueue.worker;

import edu.osdemo.miniqueue.sync.MessageQueueEngine;

public final class ConsumerTask implements Runnable {
    private final WorkerState state;
    private final MessageQueueEngine queue;
    private final int delayMillis;
    private final boolean repeat;
    private final Runnable beforeOperation;

    public ConsumerTask(WorkerState state, MessageQueueEngine queue, int delayMillis,
                        boolean repeat, Runnable beforeOperation) {
        this.state = state;
        this.queue = queue;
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
                state.setStatus("CONSUMING");
                queue.take(state.name());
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
