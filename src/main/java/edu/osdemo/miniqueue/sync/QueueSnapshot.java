package edu.osdemo.miniqueue.sync;

import edu.osdemo.miniqueue.model.Message;

import java.util.List;

public record QueueSnapshot(int capacity, List<Message> messages, long totalProduced, long totalConsumed) {
    public QueueSnapshot {
        messages = List.copyOf(messages);
    }

    public int size() {
        return messages.size();
    }

    public boolean invariantHolds() {
        return totalProduced == totalConsumed + size();
    }
}
