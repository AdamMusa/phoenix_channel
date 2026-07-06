import 'package:flutter_test/flutter_test.dart';
import 'package:phoenix_channel/phoenix_channel.dart';

void main() {
  group('Channel', () {
    test('join sends phx_join and marks channel joined on ok reply', () async {
      final socket = FakeSocket();
      final channel = Channel(
        socket: socket,
        topic: 'room:lobby',
        params: {'token': 'abc'},
      );

      Object? joinedPayload;
      channel.onJoin = (payload) => joinedPayload = payload;

      final response = await channel.join(params: {'cursor': 1});

      expect(channel.state, ChannelState.joined);
      expect(response?['payload']?['status'], 'ok');
      expect(joinedPayload, {'status': 'ok', 'response': {}});
      expect(socket.pushes.single, {
        'topic': 'room:lobby',
        'event': 'phx_join',
        'payload': {'token': 'abc', 'cursor': 1},
        'joinRef': '0',
        'timeoutMs': null,
      });
    });

    test('push only sends when joined and supports non-map payloads', () async {
      final socket = FakeSocket();
      final channel = Channel(socket: socket, topic: 'room:lobby');

      expect(
          await channel.push(event: 'before_join', payload: 'ignored'), null);

      await channel.join();
      await channel.push(event: 'file_chunk', payload: [1, 2, 3], timeoutMs: 5);

      expect(socket.pushes.last, {
        'topic': 'room:lobby',
        'event': 'file_chunk',
        'payload': [1, 2, 3],
        'joinRef': null,
        'timeoutMs': 5,
      });
    });

    test('off removes only the matching channel event callback', () {
      final socket = FakeSocket();
      final channel = Channel(socket: socket, topic: 'room:lobby');
      final seen = <Object?>[];

      void first(Object? payload) => seen.add({'first': payload});
      void second(Object? payload) => seen.add({'second': payload});

      channel.on('new_msg', first);
      channel.on('new_msg', second);
      channel.off('new_msg', first);

      socket.emit('room:lobby', 'new_msg', {'body': 'hello'});

      expect(seen, [
        {
          'second': {'body': 'hello'},
        }
      ]);
      expect(socket.listenerCount('room:lobby', 'new_msg'), 1);

      channel.off('new_msg', second);

      expect(socket.listenerCount('room:lobby', 'new_msg'), 0);
    });

    test('phx_error marks channel errored and calls onError', () {
      final socket = FakeSocket();
      final channel = Channel(socket: socket, topic: 'room:lobby');
      Object? errorPayload;

      channel.onError = (payload) => errorPayload = payload;
      socket.emit('room:lobby', 'phx_error', {'reason': 'crashed'});

      expect(channel.state, ChannelState.errored);
      expect(errorPayload, {'reason': 'crashed'});
    });

    test('phx_close marks channel closed and calls onClose', () {
      final socket = FakeSocket();
      final channel = Channel(socket: socket, topic: 'room:lobby');
      Object? closePayload;

      channel.onClose = (payload) => closePayload = payload;
      socket.emit('room:lobby', 'phx_close', {'reason': 'left'});

      expect(channel.state, ChannelState.closed);
      expect(closePayload, {'reason': 'left'});
    });

    test('duplicate topic registration closes existing channel', () {
      final socket = FakeSocket();
      final first = Channel(socket: socket, topic: 'room:lobby');
      Object? closePayload;
      first.onClose = (payload) => closePayload = payload;

      Channel(socket: socket, topic: 'room:lobby');

      expect(first.state, ChannelState.closed);
      expect(closePayload, {'reason': 'duplicate_join'});
    });
  });
}

class FakeSocket extends Socket {
  FakeSocket() : super(url: 'ws://localhost:4000', path: '/socket/websocket');

  final pushes = <Map<String, Object?>>[];
  final _listeners = <String, List<MessageCallback>>{};
  final _openCallbacks = <void Function()>[];
  final _closeCallbacks = <void Function()>[];
  final _channelClosers = <String, void Function()>{};
  var _ref = 0;

  @override
  bool get isConnected => true;

  @override
  Future<void> connect() async {}

  @override
  String makeRef() => (_ref++).toString();

  @override
  Future<Map<String, dynamic>>? push({
    required String topic,
    required String event,
    Object? payload,
    String? joinRef,
    int? timeoutMs,
  }) async {
    pushes.add({
      'topic': topic,
      'event': event,
      'payload': payload,
      'joinRef': joinRef,
      'timeoutMs': timeoutMs,
    });

    return {
      'join_ref': joinRef,
      'ref': makeRef(),
      'topic': topic,
      'event': 'phx_reply',
      'payload': {'status': 'ok', 'response': {}},
    };
  }

  @override
  void on(String topic, String event, MessageCallback callback) {
    _listeners.putIfAbsent('$topic:$event', () => []).add(callback);
  }

  @override
  void off(String topic, String event, MessageCallback callback) {
    _listeners['$topic:$event']?.remove(callback);
  }

  @override
  void onOpen(void Function() callback) {
    _openCallbacks.add(callback);
  }

  @override
  void offOpen(void Function() callback) {
    _openCallbacks.remove(callback);
  }

  @override
  void onClose(void Function() callback) {
    _closeCallbacks.add(callback);
  }

  @override
  void offClose(void Function() callback) {
    _closeCallbacks.remove(callback);
  }

  @override
  void registerChannel(String topic, void Function() closeExisting) {
    final existing = _channelClosers[topic];
    if (existing != null && existing != closeExisting) {
      existing();
    }
    _channelClosers[topic] = closeExisting;
  }

  @override
  void unregisterChannel(String topic, void Function() closeExisting) {
    if (_channelClosers[topic] == closeExisting) {
      _channelClosers.remove(topic);
    }
  }

  void emit(String topic, String event, Object? payload) {
    final callbacks = List<MessageCallback>.from(
      _listeners['$topic:$event'] ?? const [],
    );
    for (final callback in callbacks) {
      callback({
        'join_ref': null,
        'ref': null,
        'topic': topic,
        'event': event,
        'payload': payload,
      });
    }
  }

  int listenerCount(String topic, String event) {
    return _listeners['$topic:$event']?.length ?? 0;
  }
}
