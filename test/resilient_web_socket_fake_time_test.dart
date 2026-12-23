import 'dart:async';
import 'dart:convert';

import 'package:fake_async/fake_async.dart';
import 'package:resilient_ws/resilient_ws.dart';
import 'package:test/test.dart';
import 'package:web_socket_channel/web_socket_channel.dart';

import 'support/fake_channel.dart';

/// Records every channel the socket asks for, with the fake time it asked.
class Harness {
  Harness(this.async);
  final FakeAsync async;
  final List<FakeChannel> channels = [];
  final List<Duration> connectTimes = [];

  /// When true, every new channel accepts its handshake immediately.
  bool autoAccept = true;

  /// When true, channels keep delivering after the client let go of them.
  bool leaky = false;

  WebSocketChannel connect(Uri url,
      {required Map<String, String> headers, Iterable<String>? protocols}) {
    final c = FakeChannel(url, headers, leaky: leaky);
    channels.add(c);
    connectTimes.add(async.elapsed);
    if (autoAccept) c.accept();
    return c;
  }
}

ResilientWebSocket<Object?> socket(
  Harness h, {
  Backoff? backoff,
  Heartbeat? heartbeat,
  Duration stableAfter = const Duration(seconds: 10),
  Stream<bool>? network,
  TokenProvider? tokenProvider,
  Duration connectTimeout = const Duration(seconds: 10),
}) =>
    ResilientWebSocket<Object?>(
      url: Uri.parse('ws://example.test/ws'),
      codec: const JsonMessageCodec<Object?>(),
      connector: h.connect,
      backoff: backoff ??
          Backoff(
            initial: const Duration(seconds: 1),
            max: const Duration(seconds: 30),
            jitter: 0,
          ),
      heartbeat: heartbeat,
      stableAfter: stableAfter,
      networkAvailable: network,
      tokenProvider: tokenProvider,
      connectTimeout: connectTimeout,
    );

void main() {
  test('backoff delays are 1, 2, 4, 8, 16, 30, 30 seconds', () {
    fakeAsync((async) {
      final h = Harness(async)..autoAccept = false;
      final ws = socket(h);
      ws.connect();
      async.flushMicrotasks();
      final delays = <Duration>[];
      for (var i = 0; i < 7; i++) {
        final count = h.channels.length;
        final rejectedAt = async.elapsed;
        h.channels.last.reject();
        // Advance one second at a time until the next attempt appears.
        while (h.channels.length == count) {
          async.elapse(const Duration(milliseconds: 100));
        }
        delays.add(h.connectTimes.last - rejectedAt);
      }
      expect(delays.map((d) => d.inMilliseconds),
          [1000, 2000, 4000, 8000, 16000, 30000, 30000]);
      ws.close();
      async.flushMicrotasks();
    });
  });

  test('retryScheduled emits the delay of every scheduled reconnect', () {
    fakeAsync((async) {
      final h = Harness(async)..autoAccept = false;
      final network = StreamController<bool>();
      final ws = socket(h, network: network.stream);
      final delays = <int>[];
      var done = false;
      ws.retryScheduled
          .listen((d) => delays.add(d.inSeconds), onDone: () => done = true);
      ws.connect();
      async.flushMicrotasks();
      expect(delays, isEmpty, reason: 'the first attempt starts at once');
      h.channels.last.reject();
      async.flushMicrotasks();
      expect(delays, [1]);
      expect(h.channels, hasLength(1), reason: 'emitted before the wait');
      async.elapse(const Duration(seconds: 1));
      expect(h.channels, hasLength(2));

      // Offline: the failure schedules nothing.
      network.add(false);
      async.flushMicrotasks();
      h.channels.last.reject();
      async.flushMicrotasks();
      expect(delays, [1]);

      ws.close();
      async.flushMicrotasks();
      expect(done, isTrue);
      network.close();
    });
  });

  test('a handshake that never completes times out and is retried', () {
    fakeAsync((async) {
      final h = Harness(async)..autoAccept = false;
      final errors = <Object>[];
      final ws = socket(h, connectTimeout: const Duration(seconds: 5));
      ws.errors.listen(errors.add);
      ws.connect();
      async.elapse(const Duration(seconds: 5, milliseconds: 1));
      expect(errors.single, isA<TimeoutException>());
      expect(h.channels.single.clientClosed, isTrue);
      async.elapse(const Duration(seconds: 1));
      expect(h.channels, hasLength(2));
      ws.close();
      async.flushMicrotasks();
    });
  });

  test('backoff resets once a connection stayed up for stableAfter', () {
    fakeAsync((async) {
      final h = Harness(async);
      final ws = socket(h, stableAfter: const Duration(seconds: 10));
      ws.connect();
      async.flushMicrotasks();

      // Flapping: each connection dies right away, so delays keep growing.
      final delays = <Duration>[];
      for (var i = 0; i < 3; i++) {
        final count = h.channels.length;
        final droppedAt = async.elapsed;
        h.channels.last.serverClose(1011);
        while (h.channels.length == count) {
          async.elapse(const Duration(milliseconds: 100));
        }
        delays.add(h.connectTimes.last - droppedAt);
      }
      expect(delays.map((d) => d.inSeconds), [1, 2, 4]);

      // Now the connection survives 10 s: the next drop starts at 1 s again.
      async.elapse(const Duration(seconds: 10));
      final count = h.channels.length;
      final droppedAt = async.elapsed;
      h.channels.last.serverClose(1011);
      while (h.channels.length == count) {
        async.elapse(const Duration(milliseconds: 100));
      }
      expect((h.connectTimes.last - droppedAt).inSeconds, 1);
      ws.close();
      async.flushMicrotasks();
    });
  });

  test('heartbeat: pings on interval, reconnects when a pong is late', () {
    fakeAsync((async) {
      final h = Harness(async);
      final errors = <Object>[];
      final ws = socket(
        h,
        heartbeat: const Heartbeat(
          interval: Duration(seconds: 20),
          timeout: Duration(seconds: 5),
        ),
      );
      ws.errors.listen(errors.add);
      ws.connect();
      async.flushMicrotasks();
      final first = h.channels.single;

      async.elapse(const Duration(seconds: 20));
      expect(first.sent, [
        jsonEncode({'type': 'ping'})
      ]);
      first.push(jsonEncode({'type': 'pong'}));
      async.elapse(const Duration(seconds: 10));
      expect(h.channels, hasLength(1));

      // Second ping at t=40 s gets no answer; at t=45 s the socket is dropped.
      async.elapse(const Duration(seconds: 10));
      expect(first.sent, hasLength(2));
      async.elapse(const Duration(seconds: 4));
      expect(first.clientClosed, isFalse);
      async.elapse(const Duration(seconds: 1));
      expect(first.clientClosed, isTrue);
      expect(errors.single, isA<HeartbeatTimeoutException>());
      expect(ws.state, ConnectionStatus.reconnecting);
      async.elapse(const Duration(seconds: 1));
      expect(h.channels, hasLength(2));
      expect(ws.state, ConnectionStatus.open);
      ws.close();
      async.flushMicrotasks();
    });
  });

  test('heartbeat: any inbound frame proves the link is alive', () {
    fakeAsync((async) {
      final h = Harness(async);
      final ws = socket(
        h,
        heartbeat: const Heartbeat(
          interval: Duration(seconds: 20),
          timeout: Duration(seconds: 5),
        ),
      );
      ws.connect();
      async.flushMicrotasks();
      async.elapse(const Duration(seconds: 21));
      h.channels.single.push(jsonEncode({'data': 1}));
      async.elapse(const Duration(seconds: 10));
      expect(h.channels, hasLength(1));
      ws.close();
      async.flushMicrotasks();
    });
  });

  test('network loss pauses reconnects; its return reconnects at once', () {
    fakeAsync((async) {
      final h = Harness(async);
      final network = StreamController<bool>(sync: true);
      final ws = socket(h, network: network.stream);
      ws.connect();
      async.flushMicrotasks();

      // Build up some backoff first.
      for (var i = 0; i < 3; i++) {
        final count = h.channels.length;
        h.channels.last.serverClose(1011);
        while (h.channels.length == count) {
          async.elapse(const Duration(milliseconds: 100));
        }
      }
      network.add(false);
      h.channels.last.serverClose(1006);
      async.elapse(const Duration(minutes: 5));
      expect(h.channels, hasLength(4));
      expect(ws.state, ConnectionStatus.reconnecting);

      network.add(true);
      async.flushMicrotasks();
      expect(h.channels, hasLength(5));
      expect(ws.state, ConnectionStatus.open);
      ws.close();
      network.close();
      async.flushMicrotasks();
    });
  });

  test('connect() while the network is down waits for it', () {
    fakeAsync((async) {
      final h = Harness(async);
      final network = StreamController<bool>(sync: true);
      final ws = socket(h, network: network.stream);
      network.add(false);
      ws.connect();
      async.elapse(const Duration(minutes: 1));
      expect(h.channels, isEmpty);
      network.add(true);
      async.flushMicrotasks();
      expect(h.channels, hasLength(1));
      ws.close();
      network.close();
      async.flushMicrotasks();
    });
  });

  test('network going away while open leaves the connection alone', () {
    fakeAsync((async) {
      final h = Harness(async);
      final network = StreamController<bool>(sync: true);
      final ws = socket(h, network: network.stream);
      ws.connect();
      async.flushMicrotasks();
      network.add(false);
      network.add(true);
      async.elapse(const Duration(seconds: 5));
      expect(h.channels, hasLength(1));
      expect(ws.state, ConnectionStatus.open);
      ws.close();
      network.close();
      async.flushMicrotasks();
    });
  });

  test('frames from a replaced connection are ignored', () {
    fakeAsync((async) {
      final h = Harness(async);
      final ws = socket(h);
      final received = <Object?>[];
      ws.messages.listen(received.add);
      ws.connect();
      async.flushMicrotasks();
      final first = h.channels.single;
      ws.reconnect();
      async.flushMicrotasks();
      expect(h.channels, hasLength(2));
      expect(first.clientClosed, isTrue);
      h.channels.last.push(jsonEncode('new'));
      async.flushMicrotasks();
      expect(received, ['new']);
      ws.close();
      async.flushMicrotasks();
    });
  });

  group('late events from a replaced connection', () {
    // The old channel keeps delivering after reconnect() let go of it, so
    // only the generation check stands between it and the client.
    test('change nothing while the new connection is still connecting', () {
      fakeAsync((async) {
        final h = Harness(async)..leaky = true;
        final ws = socket(h);
        final received = <Object?>[];
        final states = <ConnectionStatus>[];
        final errors = <Object>[];
        ws.messages.listen(received.add);
        ws.states.listen(states.add);
        ws.errors.listen(errors.add);
        ws.subscribe('news');
        ws.connect();
        async.flushMicrotasks();
        final old = h.channels.single;
        expect(old.sent, [
          jsonEncode({'op': 'sub', 'topic': 'news'})
        ]);

        h.autoAccept = false;
        ws.reconnect();
        async.flushMicrotasks();
        expect(old.clientClosed, isTrue);
        expect(h.channels, hasLength(2));
        ws.send('a');
        ws.send('b');
        expect(ws.bufferedCount, 2);
        final statesBefore = [...states];

        old.push(jsonEncode('late frame'));
        old.pushError(StateError('late error'));
        // A permanent code would stop the client if it were believed.
        old.serverClose(4401, 'late close');
        async.elapse(const Duration(seconds: 5));

        expect(received, isEmpty);
        expect(errors, isEmpty);
        expect(states, statesBefore);
        expect(ws.state, ConnectionStatus.reconnecting);
        expect(ws.closeCode, isNull);
        expect(h.channels, hasLength(2), reason: 'no extra reconnect');
        expect(ws.bufferedCount, 2);
        expect(old.sent, hasLength(1), reason: 'nothing sent to the old one');

        final current = h.channels.last..accept();
        async.flushMicrotasks();
        expect(ws.state, ConnectionStatus.open);
        expect(current.sent, [
          jsonEncode({'op': 'sub', 'topic': 'news'}),
          jsonEncode('a'),
          jsonEncode('b'),
        ]);
        expect(ws.bufferedCount, 0);

        async.elapse(const Duration(minutes: 1));
        expect(h.channels, hasLength(2));
        expect(current.sent, hasLength(3), reason: 'nothing sent twice');
        expect(received, isEmpty);
        expect(errors, isEmpty);
        ws.close();
        async.flushMicrotasks();
      });
    });

    test('leave the open replacement connection alone', () {
      fakeAsync((async) {
        final h = Harness(async)..leaky = true;
        final ws = socket(h);
        final received = <Object?>[];
        final states = <ConnectionStatus>[];
        final errors = <Object>[];
        ws.messages.listen(received.add);
        ws.states.listen(states.add);
        ws.errors.listen(errors.add);
        ws.connect();
        async.flushMicrotasks();
        final old = h.channels.single;
        ws.reconnect();
        async.flushMicrotasks();
        final current = h.channels.last;
        expect(h.channels, hasLength(2));
        expect(ws.state, ConnectionStatus.open);
        final statesBefore = [...states];

        old.push(jsonEncode('late frame'));
        old.pushError(StateError('late error'));
        old.serverClose(1011);
        async.elapse(const Duration(minutes: 1));

        expect(received, isEmpty);
        expect(errors, isEmpty);
        expect(states, statesBefore);
        expect(ws.state, ConnectionStatus.open);
        expect(h.channels, hasLength(2), reason: 'no extra reconnect');

        ws.send('x');
        current.push(jsonEncode('fresh'));
        async.flushMicrotasks();
        expect(current.sent, [jsonEncode('x')]);
        expect(old.sent, isEmpty);
        expect(ws.bufferedCount, 0);
        expect(received, ['fresh']);
        ws.close();
        async.flushMicrotasks();
      });
    });

    test('a pong from the old connection does not satisfy the heartbeat', () {
      fakeAsync((async) {
        final h = Harness(async)..leaky = true;
        final errors = <Object>[];
        final ws = socket(
          h,
          heartbeat: const Heartbeat(
            interval: Duration(seconds: 20),
            timeout: Duration(seconds: 5),
          ),
        );
        ws.errors.listen(errors.add);
        ws.connect();
        async.flushMicrotasks();
        final old = h.channels.single;
        ws.reconnect();
        async.flushMicrotasks();
        final current = h.channels.last;

        async.elapse(const Duration(seconds: 20));
        expect(current.sent, [
          jsonEncode({'type': 'ping'})
        ]);
        old.push(jsonEncode({'type': 'pong'}));
        async.elapse(const Duration(seconds: 5));
        expect(errors.single, isA<HeartbeatTimeoutException>());
        expect(current.clientClosed, isTrue);
        ws.close();
        async.flushMicrotasks();
      });
    });
  });

  test('token provider is called on every connect', () {
    fakeAsync((async) {
      final h = Harness(async);
      var n = 0;
      final ws = socket(h, tokenProvider: () => 'tok${++n}');
      ws.connect();
      async.flushMicrotasks();
      h.channels.last.serverClose(1011);
      async.elapse(const Duration(seconds: 1));
      h.channels.last.serverClose(1011);
      async.elapse(const Duration(seconds: 2));
      expect(h.channels.map((c) => c.url.queryParameters['token']),
          ['tok1', 'tok2', 'tok3']);
      ws.close();
      async.flushMicrotasks();
    });
  });
}
