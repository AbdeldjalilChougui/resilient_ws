# Contributing to resilient_ws

Bug reports, fixes and ideas are welcome.

## Reporting a bug

Open an issue with:

- the `resilient_ws` and Dart (or Flutter) versions,
- the platform: Android, iOS, desktop, server or web,
- which client you use (`ResilientWebSocket` or `SseClient`) and how you configure it,
- what `states` and `errors` emitted, in order. Remove tokens and private URLs first.

## Working on the code

```sh
dart pub get
dart format lib test example
dart analyze --fatal-infos
dart test -p vm
dart test -p chrome test/web_integration_test.dart
```

CI runs the same checks. The package supports Dart 3.5, but the `lints`
dev dependency needs 3.8, so you need Dart 3.8 or later to work on it.

### Tests

- `*_fake_time_test.dart` cover delays, timeouts and reconnect order with
  `fake_async`. Put anything about timing here: these tests are exact and do not
  depend on how busy the machine is.
- `*_io_test.dart` use a real local server. Wait for a condition with
  `eventually` instead of sleeping for a fixed time, and keep timeouts generous.
- `web_integration_test.dart` runs in Chrome against `support/hybrid_server.dart`.

### Pull requests

- Keep one change per pull request, with a test that fails without it.
- Add a line to `CHANGELOG.md` under the next version.
- Document public members, and update the README when behaviour changes.
