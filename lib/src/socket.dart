import 'dart:async';
import 'package:web_socket_client/web_socket_client.dart';

import 'serializer.dart';

/// Represents the connection state of a Phoenix Socket
enum SocketState {
  connecting,
  open,
  closing,
  closed,
}

/// Callback function type for socket state changes
typedef SocketStateCallback = void Function(SocketState state);

/// Callback function type for socket errors
typedef SocketErrorCallback = void Function(dynamic error);

/// Callback function type for messages received from the server
typedef MessageCallback = void Function(Map<String, dynamic> message);

/// A Socket represents a connection to a Phoenix server
class Socket {
  final String _url;
  final String _path;
  final Map<String, String>? _params;
  final Map<String, String>? _headers;
  final String _vsn;
  final PhoenixSerializer _serializer;
  final Backoff? _backoff;
  final Duration? _connectionTimeout;

  WebSocket? _webSocket;
  SocketState _state = SocketState.closed;
  Timer? _heartbeatTimer;
  int _messageRef = 0;
  final Map<String, _PendingPush> _pendingMessages = {};
  final Map<String, List<MessageCallback>> _messageCallbacks = {};
  final Map<String, void Function()> _channelClosers = {};
  final List<void Function()> _openCallbacks = [];
  final List<void Function()> _closeCallbacks = [];

  SocketStateCallback? onStateChange;
  SocketErrorCallback? onError;
  MessageCallback? onMessage;

  /// The heartbeat interval in milliseconds (default: 30000)
  int heartbeatIntervalMs = 30000;

  /// Default timeout for pushes in milliseconds (default: 10000)
  int timeoutMs = 10000;

  /// Constant reconnect delay in milliseconds.
  ///
  /// Used when [backoff] is not supplied.
  late final int reconnectAfterMs;

  /// Maximum reconnect window expressed as reconnect attempts.
  ///
  /// Used to configure the underlying WebSocket connection timeout.
  late final int maxReconnectAttempts;

  StreamSubscription? _messageSubscription;
  StreamSubscription? _connectionSubscription;

  /// Creates a new Socket instance
  ///
  /// [url] - The WebSocket URL (e.g., "ws://localhost:4000")
  /// [path] - The socket path (e.g., "/mobile/websocket")
  /// [params] - Optional query parameters
  /// [headers] - Optional headers
  /// [vsn] - The version string (default: "2.0.0")
  /// [serializer] - Encodes and decodes Phoenix transport messages
  Socket({
    required String url,
    required String path,
    Map<String, String>? params,
    Map<String, String>? headers,
    String vsn = "2.0.0",
    PhoenixSerializer serializer = const JsonPhoenixSerializer(),
    Backoff? backoff,
    Duration? connectionTimeout,
    int reconnectAfterMs = 5000,
    int maxReconnectAttempts = 5,
  })  : _url = url,
        _path = path,
        _params = params,
        _headers = headers,
        _vsn = vsn,
        _serializer = serializer,
        _backoff = backoff,
        _connectionTimeout = connectionTimeout,
        reconnectAfterMs = reconnectAfterMs,
        maxReconnectAttempts = maxReconnectAttempts;

  /// Builds the full WebSocket URL
  String get _fullUrl {
    final uri = Uri.parse(_url);
    final pathSegments = uri.pathSegments.toList();
    pathSegments.addAll(_path.split('/').where((s) => s.isNotEmpty));

    final queryParams = <String, String>{
      'vsn': _vsn,
      if (_params != null) ..._params!,
    };

    return uri
        .replace(
          pathSegments: pathSegments,
          queryParameters: queryParams,
        )
        .toString();
  }

  /// Gets the current socket state
  SocketState get state => _state;

  /// Checks if the socket is connected
  bool get isConnected => _state == SocketState.open;

  /// Generates a unique message reference.
  String makeRef() => (_messageRef++).toString();

  /// Connects to the Phoenix server
  Future<void> connect() async {
    if (_state == SocketState.open || _state == SocketState.connecting) {
      return;
    }

    _state = SocketState.connecting;
    _updateState();

    try {
      final uri = Uri.parse(_fullUrl);
      _webSocket = WebSocket(
        uri,
        headers: _headers,
        backoff: _backoff ??
            ConstantBackoff(Duration(milliseconds: reconnectAfterMs)),
        timeout: _connectionTimeout ??
            Duration(
              milliseconds: reconnectAfterMs * maxReconnectAttempts,
            ),
      );

      // Monitor connection state
      _connectionSubscription =
          _webSocket!.connection.listen((connectionState) {
        if (connectionState is Connected || connectionState is Reconnected) {
          if (_state != SocketState.open) {
            _state = SocketState.open;
            _updateState();
            _startHeartbeat();
            for (final callback in List<void Function()>.from(_openCallbacks)) {
              callback();
            }
          }
        } else if (connectionState is Connecting) {
          if (_state != SocketState.connecting) {
            _state = SocketState.connecting;
            _updateState();
          }
        } else if (connectionState is Disconnecting) {
          if (_state != SocketState.closing) {
            _state = SocketState.closing;
            _updateState();
          }
        } else if (connectionState is Disconnected) {
          _state = SocketState.closed;
          _updateState();
          _stopHeartbeat();
          _completePendingWithError(
            connectionState.error ?? StateError('Socket disconnected.'),
          );
          for (final callback in List<void Function()>.from(_closeCallbacks)) {
            callback();
          }
          if (connectionState.error != null) {
            _handleError(connectionState.error);
          }
        } else if (connectionState is Reconnecting) {
          _state = SocketState.connecting;
          _updateState();
        }
      });

      // Listen to messages
      _messageSubscription = _webSocket!.messages.listen(
        _handleMessage,
        onError: _handleError,
        onDone: _handleClose,
        cancelOnError: false,
      );

      // Wait for connection to be established
      await _webSocket!.connection
          .firstWhere(
        (state) =>
            state is Connected || state is Reconnected || state is Disconnected,
      )
          .then((state) {
        if (state is Disconnected) {
          _state = SocketState.closed;
          _updateState();
          if (state.error != null) {
            _handleError(state.error);
          }
        }
      });
    } catch (e) {
      _state = SocketState.closed;
      _updateState();
      _handleError(e);
    }
  }

  /// Disconnects from the Phoenix server
  void disconnect() {
    _stopHeartbeat();
    _messageSubscription?.cancel();
    _messageSubscription = null;
    _connectionSubscription?.cancel();
    _connectionSubscription = null;

    if (_webSocket != null) {
      _state = SocketState.closing;
      _updateState();
      _webSocket!.close();
      _webSocket = null;
    }

    _state = SocketState.closed;
    _updateState();
    _completePendingWithError(StateError('Socket disconnected.'));
  }

  /// Sends a message to the server
  ///
  /// Returns a Future that completes with the server's reply
  Future<Map<String, dynamic>>? push({
    required String topic,
    required String event,
    Object? payload,
    String? joinRef,
    int? timeoutMs,
  }) {
    if (_state != SocketState.open || _webSocket == null) {
      return null;
    }

    final ref = makeRef();
    final message = [
      joinRef,
      ref,
      topic,
      event,
      payload,
    ];

    final pending = _PendingPush(
      Completer<Map<String, dynamic>>(),
      Timer(Duration(milliseconds: timeoutMs ?? this.timeoutMs), () {
        final removed = _pendingMessages.remove(ref);
        removed?.completeError(TimeoutException(
          'Push timed out for $topic:$event.',
          Duration(milliseconds: timeoutMs ?? this.timeoutMs),
        ));
      }),
    );
    _pendingMessages[ref] = pending;

    try {
      _webSocket!.send(_serializer.encode(message));
    } catch (e) {
      _pendingMessages.remove(ref);
      pending.completeError(e);
    }

    return pending.completer.future;
  }

  /// Handles incoming messages from the server
  void _handleMessage(Object? data) {
    try {
      final message = _serializer.decode(data);

      if (message.length < 4) {
        return;
      }

      final joinRef = message[0];
      final ref = message[1]?.toString();
      final topic = message[2]?.toString();
      final event = message[3]?.toString();
      final payload = message.length > 4 ? _asMap(message[4]) : null;

      final messageMap = {
        'join_ref': joinRef,
        'ref': ref,
        'topic': topic,
        'event': event,
        'payload': payload ?? <String, dynamic>{},
      };

      // Handle reply messages
      if (ref != null && _pendingMessages.containsKey(ref)) {
        final pending = _pendingMessages.remove(ref);
        pending?.complete(messageMap);
      }

      // Trigger callbacks
      if (onMessage != null) {
        onMessage!(messageMap);
      }

      if (topic != null && event != null) {
        final callbacks = _messageCallbacks['$topic:$event'] ?? [];
        for (final callback in callbacks) {
          callback(messageMap);
        }
      }
    } catch (e) {
      _handleError(e);
    }
  }

  Object? _asMap(Object? value) {
    if (value == null) {
      return null;
    }

    if (value is Map<String, dynamic>) {
      return value;
    }

    if (value is Map) {
      return Map<String, dynamic>.from(value);
    }

    return value;
  }

  void _completePendingWithError(Object error) {
    final pending = Map<String, _PendingPush>.from(_pendingMessages);
    _pendingMessages.clear();
    for (final push in pending.values) {
      push.completeError(error);
    }
  }

  /// Handles WebSocket errors
  void _handleError(dynamic error) {
    if (onError != null) {
      onError!(error);
    }
  }

  /// Handles WebSocket close events
  void _handleClose() {
    _state = SocketState.closed;
    _updateState();
    _stopHeartbeat();
    _webSocket = null;
    _completePendingWithError(StateError('Socket closed.'));
    for (final callback in List<void Function()>.from(_closeCallbacks)) {
      callback();
    }
  }

  /// Updates the socket state and triggers callbacks
  void _updateState() {
    if (onStateChange != null) {
      onStateChange!(_state);
    }
  }

  /// Starts the heartbeat mechanism
  void _startHeartbeat() {
    _stopHeartbeat();
    _heartbeatTimer = Timer.periodic(
      Duration(milliseconds: heartbeatIntervalMs),
      (_) => _sendHeartbeat(),
    );
  }

  /// Stops the heartbeat mechanism
  void _stopHeartbeat() {
    _heartbeatTimer?.cancel();
    _heartbeatTimer = null;
  }

  /// Sends a heartbeat message to keep the connection alive
  void _sendHeartbeat() {
    if (_state == SocketState.open) {
      push(
        topic: 'phoenix',
        event: 'heartbeat',
        payload: {},
        joinRef:
            null, // join_reference must be null for heartbeat per Phoenix spec
      );
    }
  }

  /// Registers a callback for messages on a specific topic and event
  void on(String topic, String event, MessageCallback callback) {
    final key = '$topic:$event';
    if (!_messageCallbacks.containsKey(key)) {
      _messageCallbacks[key] = [];
    }
    _messageCallbacks[key]!.add(callback);
  }

  /// Removes a callback for messages on a specific topic and event
  void off(String topic, String event, MessageCallback callback) {
    final key = '$topic:$event';
    _messageCallbacks[key]?.remove(callback);
  }

  /// Registers a callback for socket open/reopen events.
  void onOpen(void Function() callback) {
    _openCallbacks.add(callback);
  }

  /// Removes a socket open callback.
  void offOpen(void Function() callback) {
    _openCallbacks.remove(callback);
  }

  /// Registers a callback for socket close events.
  void onClose(void Function() callback) {
    _closeCallbacks.add(callback);
  }

  /// Removes a socket close callback.
  void offClose(void Function() callback) {
    _closeCallbacks.remove(callback);
  }

  /// Registers a channel topic and closes any existing channel for that topic.
  void registerChannel(String topic, void Function() closeExisting) {
    final existing = _channelClosers[topic];
    if (existing != null && existing != closeExisting) {
      existing();
    }
    _channelClosers[topic] = closeExisting;
  }

  /// Removes a channel topic registration.
  void unregisterChannel(String topic, void Function() closeExisting) {
    if (_channelClosers[topic] == closeExisting) {
      _channelClosers.remove(topic);
    }
  }
}

class _PendingPush {
  final Completer<Map<String, dynamic>> completer;
  final Timer timer;

  _PendingPush(this.completer, this.timer);

  void complete(Map<String, dynamic> message) {
    timer.cancel();
    if (!completer.isCompleted) {
      completer.complete(message);
    }
  }

  void completeError(Object error) {
    timer.cancel();
    if (!completer.isCompleted) {
      completer.completeError(error);
    }
  }
}
