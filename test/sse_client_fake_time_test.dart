import 'dart:async';
import 'dart:convert';
import 'dart:math';

import 'package:fake_async/fake_async.dart';
import 'package:http/http.dart' as http;
import 'package:http/testing.dart';
import 'package:resilient_ws/resilient_ws.dart';
import 'package:test/test.dart';

/// A [Random] that always returns the same double.
class FixedRandom implements Random {
  FixedRandom(this.value);
  final double value;
  @override
  double nextDouble() => value;
  @override
  int nextInt(int max) => (value * max).floor();
  @override
  bool nextBool() => value >= 0.5;
}

/// A scripted server: each request gets the next response builder.
class Script {
  Script(this.async);
  final FakeAsync async;
  final List<Duration> requestTimes = [];
  final List<http.BaseRequest> requests = [];
  final List<StreamController<List<int>>> bodies = [];

  /// Status per request; defaults to 200 once the list runs out.
  final List<int> statuses = [];

  late final http.Client client = MockClient.streaming((req, _) async {
    requests.add(req);
    requestTimes.add(async.elapsed);
    final i = requests.length - 1;
    final status = i < statuses.length ? statuses[i] : 200;
    final body = StreamController<List<int>>();
    bodies.add(body);
    if (status != 200) unawaited(body.close());
    return http.StreamedResponse(body.stream, status,
        headers: {'content-type': 'text/event-stream'});
  });

  void write(String text) => bodies.last.add(utf8.encode(text));
  void end() => bodies.last.close();
}

SseClient make(
  Script s, {
  Duration retry = const Duration(seconds: 3),
  Duration maxRetry = const Duration(seconds: 30),
  double retryJitter = 0,
  Random? random,
  Duration? idleTimeout,
  Stream<bool>? network,
}) =>
    SseClient(
      url: Uri.parse('https://example.test/events'),
      client: s.client,
      retry: retry,
      maxRetry: maxRetry,
      retryJitter: retryJitter,
      random: random,
      idleTimeout: idleTimeout,
      networkAvailable: network,
    );

void main() {
  test('honours the server retry field exactly', () {
    fakeAsync((async) {
      final s = Script(async);
      final c = make(s);
      c.connect();
      async.flushMicrotasks();
      s.write('retry: 5000\ndata: x\n\n');
      async.flushMicrotasks();
      expect(c.reconnectionTime, const Duration(seconds: 5));
      final droppedAt = async.elapsed;
      s.end();
      async.elapse(const Duration(milliseconds: 4999));
      expect(s.requests, hasLength(1));
      expect(c.state, ConnectionStatus.reconnecting);
      async.elapse(const Duration(milliseconds: 1));
      expect(s.requests, hasLength(2));
      expect(s.requestTimes.last - droppedAt, const Duration(seconds: 5));
      c.close();
      async.flushMicrotasks();
    });
  });

  test('without a retry field the configured default is used', () {
    fakeAsync((async) {
      final s = Script(async);
      final c = make(s, retry: const Duration(seconds: 3));
      c.connect();
      async.flushMicrotasks();
      s.end();
      async.elapse(const Duration(seconds: 3));
      expect(s.requests, hasLength(2));
      c.close();
      async.flushMicrotasks();
    });
  });

  test('consecutive failures back off from the retry time up to maxRetry', () {
    fakeAsync((async) {
      final s = Script(async)..statuses.addAll(List.filled(6, 503));
      final c = make(s,
          retry: const Duration(seconds: 1),
          maxRetry: const Duration(seconds: 10));
      c.connect();
      async.elapse(const Duration(minutes: 1));
      final gaps = [
        for (var i = 1; i < 7; i++)
          (s.requestTimes[i] - s.requestTimes[i - 1]).inSeconds,
      ];
      expect(gaps, [1, 2, 4, 8, 10, 10]);
      // The 7th request succeeded, so the counter is back to zero.
      expect(c.state, ConnectionStatus.open);
      c.close();
      async.flushMicrotasks();
    });
  });

  test('retryJitter shortens failure delays, not below the retry time', () {
    fakeAsync((async) {
      final s = Script(async)..statuses.addAll(List.filled(5, 503));
      final c = make(s,
          retry: const Duration(seconds: 1),
          maxRetry: const Duration(seconds: 10),
          retryJitter: 0.8,
          random: FixedRandom(0.75)); // removes 60 %
      c.connect();
      async.elapse(const Duration(minutes: 1));
      final gaps = [
        for (var i = 1; i < 6; i++)
          (s.requestTimes[i] - s.requestTimes[i - 1]).inMilliseconds,
      ];
      // Un-jittered: 1, 2, 4, 8, 10 s. The first two stop at the retry time.
      expect(gaps, [1000, 1000, 1600, 3200, 4000]);
      c.close();
      async.flushMicrotasks();
    });
  });

  test('retryJitter leaves the reconnect after a clean end exact', () {
    fakeAsync((async) {
      final s = Script(async);
      final c = make(s, retryJitter: 1, random: FixedRandom(0.9));
      c.connect();
      async.flushMicrotasks();
      s.end();
      async.elapse(const Duration(milliseconds: 2999));
      expect(s.requests, hasLength(1));
      async.elapse(const Duration(milliseconds: 1));
      expect(s.requests, hasLength(2));
      c.close();
      async.flushMicrotasks();
    });
  });

  test('retryScheduled emits the delay of every scheduled reconnect', () {
    fakeAsync((async) {
      final s = Script(async)..statuses.addAll([503, 503, 503]);
      final c = make(s,
          retry: const Duration(seconds: 1),
          retryJitter: 0.5,
          random: Random(7));
      final delays = <Duration>[];
      var done = false;
      c.retryScheduled.listen(delays.add, onDone: () => done = true);
      c.connect();
      async.elapse(const Duration(seconds: 10));
      s.end(); // the 4th request was open; a clean end waits `retry`
      async.elapse(const Duration(seconds: 1));
      expect(delays, hasLength(4));
      expect(delays, [
        for (var i = 1; i < 5; i++)
          if (i < 4) s.requestTimes[i] - s.requestTimes[i - 1] else c.retry,
      ]);
      c.close();
      async.flushMicrotasks();
      expect(done, isTrue);
    });
  });

  test('retryJitter outside 0..1 is rejected', () {
    for (final bad in [-0.1, 1.1, double.nan]) {
      expect(
          () => SseClient(
              url: Uri.parse('https://example.test/'), retryJitter: bad),
          throwsArgumentError);
    }
  });

  test('a server retry above maxRetry is still honoured', () {
    fakeAsync((async) {
      final s = Script(async);
      final c = make(s, maxRetry: const Duration(seconds: 10));
      c.connect();
      async.flushMicrotasks();
      s.write('retry: 60000\n\n');
      s.end();
      async.elapse(const Duration(seconds: 59));
      expect(s.requests, hasLength(1));
      async.elapse(const Duration(seconds: 1));
      expect(s.requests, hasLength(2));
      c.close();
      async.flushMicrotasks();
    });
  });

  test('idleTimeout reconnects when nothing, not even a comment, arrives', () {
    fakeAsync((async) {
      final s = Script(async);
      final c = make(s,
          retry: const Duration(seconds: 1),
          idleTimeout: const Duration(seconds: 30));
      c.connect();
      async.flushMicrotasks();
      async.elapse(const Duration(seconds: 20));
      s.write(': keep-alive\n\n');
      async.elapse(const Duration(seconds: 20));
      expect(s.requests, hasLength(1));
      async.elapse(const Duration(seconds: 10));
      expect(c.state, ConnectionStatus.reconnecting);
      async.elapse(const Duration(seconds: 1));
      expect(s.requests, hasLength(2));
      c.close();
      async.flushMicrotasks();
    });
  });

  test('a stream replaced by idleTimeout cannot deliver late data', () {
    fakeAsync((async) {
      final s = Script(async);
      final c = make(s,
          retry: const Duration(seconds: 1),
          idleTimeout: const Duration(seconds: 30));
      final events = <String>[];
      final states = <ConnectionStatus>[];
      final errors = <Object>[];
      c.events.listen((e) => events.add(e.data));
      c.states.listen(states.add);
      c.errors.listen(errors.add);
      c.connect();
      async.flushMicrotasks();
      s.write('id: 1\ndata: a\n\n');
      async.flushMicrotasks();
      final old = s.bodies.single;

      async.elapse(const Duration(seconds: 30));
      expect(c.state, ConnectionStatus.reconnecting);
      expect(errors.single, isA<TimeoutException>());
      final statesBefore = [...states];

      // The replaced stream wakes up: an event, an error and its end.
      old.add(utf8.encode('id: 9\ndata: late\n\n'));
      old.addError(StateError('late error'));
      unawaited(old.close());
      async.elapse(const Duration(milliseconds: 999));
      expect(events, ['a']);
      expect(c.lastEventId, '1');
      expect(errors, hasLength(1));
      expect(states, statesBefore);
      expect(s.requests, hasLength(1), reason: 'no extra reconnect');

      async.elapse(const Duration(milliseconds: 1));
      expect(s.requests, hasLength(2));
      expect(s.requests[1].headers['Last-Event-ID'], '1');
      expect(c.state, ConnectionStatus.open);
      async.elapse(const Duration(seconds: 20));
      expect(s.requests, hasLength(2));
      expect(events, ['a']);
      c.close();
      async.flushMicrotasks();
    });
  });

  test('network loss pauses reconnects; its return reconnects at once', () {
    fakeAsync((async) {
      final s = Script(async);
      final network = StreamController<bool>(sync: true);
      final c = make(s, network: network.stream);
      c.connect();
      async.flushMicrotasks();
      network.add(false);
      s.end();
      async.elapse(const Duration(minutes: 10));
      expect(s.requests, hasLength(1));
      network.add(true);
      async.flushMicrotasks();
      expect(s.requests, hasLength(2));
      c.close();
      network.close();
      async.flushMicrotasks();
    });
  });

  test('no Last-Event-ID header when the ID is empty', () {
    fakeAsync((async) {
      final s = Script(async);
      final c = make(s);
      c.connect();
      async.flushMicrotasks();
      s.write('id: 3\ndata: a\n\nid\ndata: b\n\n');
      s.end();
      async.elapse(const Duration(seconds: 3));
      expect(s.requests, hasLength(2));
      expect(s.requests[1].headers.containsKey('Last-Event-ID'), isFalse);
      c.close();
      async.flushMicrotasks();
    });
  });

  test('maxAttempts stops after consecutive failures', () {
    fakeAsync((async) {
      final s = Script(async)..statuses.addAll(List.filled(10, 502));
      final errors = <Object>[];
      final c = SseClient(
        url: Uri.parse('https://example.test/events'),
        client: s.client,
        retry: const Duration(seconds: 1),
        maxAttempts: 3,
      );
      c.errors.listen(errors.add);
      c.connect();
      async.elapse(const Duration(minutes: 1));
      expect(s.requests, hasLength(3));
      expect(c.state, ConnectionStatus.closed);
      expect(errors.last, isA<RetryLimitExceededException>());
    });
  });

  test('custom headers and token header are sent', () {
    fakeAsync((async) {
      final s = Script(async);
      final c = SseClient(
        url: Uri.parse('https://example.test/events'),
        client: s.client,
        headers: {'X-App': 'demo'},
        tokenProvider: () async => 'k1',
        authHeader: 'X-Api-Key',
        tokenPrefix: '',
      );
      c.connect();
      async.flushMicrotasks();
      final h = s.requests.single.headers;
      expect(h['X-App'], 'demo');
      expect(h['X-Api-Key'], 'k1');
      expect(h['Cache-Control'], 'no-store');
      c.close();
      async.flushMicrotasks();
    });
  });
}
