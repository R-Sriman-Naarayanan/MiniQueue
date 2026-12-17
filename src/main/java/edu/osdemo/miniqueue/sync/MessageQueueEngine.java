package edu.osdemo.miniqueue.sync;

import edu.osdemo.miniqueue.model.Message;

import java.util.function.Consumer;

public interface MessageQueueEngine {
    void put(Message message, String producerName) throws InterruptedException;

    Message take(String consumerName) throws InterruptedException;

    QueueSnapshot snapshot();

    void setEventListener(Consumer<QueueEvent> listener);
}
