## 0.2.0

- `SseClient`: new `retryJitter` option. Delays after consecutive failures are
  now shortened by a random share of up to 20 % by default, but never below the
  reconnection time. Pass `retryJitter: 0` for the exact delays of 0.1.
- `ResilientWebSocket` and `SseClient`: new `retryScheduled` stream with the
  delay before each scheduled reconnect, for "Reconnecting in 5 s" messages.

## 0.1.1

- Tests: late frames, errors, pongs and close events (including a permanent
  close code) from a connection replaced by `reconnect()` are now checked
  against a channel that keeps delivering after it was dropped. They leave
  `messages`, `errors`, the state, the reconnect schedule, the heartbeat and
  the send buffer untouched, and buffered messages reach only the new
  connection, exactly once. A matching `SseClient` test covers a stream
  replaced by `idleTimeout`. No library changes.

## 0.1.0

- Initial release.
