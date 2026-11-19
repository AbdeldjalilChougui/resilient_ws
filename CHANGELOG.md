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
