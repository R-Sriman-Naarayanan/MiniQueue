package edu.osdemo.miniqueue.model;

import java.time.Instant;

public record Message(long id, String producer, String payload, Instant createdAt) {
}
