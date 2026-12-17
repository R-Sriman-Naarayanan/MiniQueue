package edu.osdemo.miniqueue.worker;

import java.util.concurrent.atomic.AtomicLong;

public final class WorkerState {
    private final String name;
    private final WorkerRole role;
    private final AtomicLong itemCount = new AtomicLong();
    private volatile String status = "IDLE";
    private volatile Thread thread;

    public WorkerState(String name, WorkerRole role) {
        this.name = name;
        this.role = role;
    }

    public String name() {
        return name;
    }

    public WorkerRole role() {
        return role;
    }

    public long itemCount() {
        return itemCount.get();
    }

    public void incrementItemCount() {
        itemCount.incrementAndGet();
    }

    public String status() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }

    public Thread thread() {
        return thread;
    }

    public void setThread(Thread thread) {
        this.thread = thread;
    }
}
