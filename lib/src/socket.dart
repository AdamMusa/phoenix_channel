import 'dart:async';
import 'dart:convert';
import 'package:web_socket_client/web_socket_client.dart';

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
  final String _vsn;

  WebSocket? _webSocket;
  SocketState _state = SocketState.closed;
  Timer? _heartbeatTimer;
  int _messageRef = 0;
  final Map<String, Completer<Map<String, dynamic>>> _pendingMessages = {};
  final Map<String, List<MessageCallback>> _messageCallbacks = {};

  SocketStateCallback? onStateChange;
  SocketErrorCallback? onError;
  MessageCallback? onMessage;

  /// The heartbeat interval in milliseconds (default: 30000)
  int heartbeatIntervalMs = 30000;

  StreamSubscription? _messageSubscription;
  StreamSubscription? _connectionSubscription;

  /// Creates a new Socket instance
  ///
  /// [url] - The WebSocket URL (e.g., "ws://localhost:4000")
  /// [path] - The socket path (e.g., "/mobile/websocket")
  /// [params] - Optional query parameters
  /// [headers] - Optional headers
  /// [vsn] - The version string (default: "2.0.0")
  Socket({
    required String url,
    required String path,
    Map<String, String>? params,
    Map<String, String>? headers,
    String vsn = "2.0.0",
  })  : _url = url,
        _path = path,
        _params = params,
        _vsn = vsn;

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

  /// Connects to the Phoenix server
  Future<void> connect() async {
    if (_state == SocketState.open || _state == SocketState.connecting) {
      return;
    }

    _state = SocketState.connecting;
    _updateState();

    try {
      final uri = Uri.parse(_fullUrl);
      _webSocket = WebSocket(uri);

      // Monitor connection state
      _connectionSubscription =
          _webSocket!.connection.listen((connectionState) {
        if (connectionState is Connected || connectionState is Reconnected) {
          if (_state != SocketState.open) {
            _state = SocketState.open;
            _updateState();
            _startHeartbeat();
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
        (message) {
          if (message is String) {
            _handleMessage(message);
          }
        },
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
    _pendingMessages.clear();
  }

  /// Sends a message to the server
  ///
  /// Returns a Future that completes with the server's reply
  Future<Map<String, dynamic>>? push({
    required String topic,
    required String event,
    required Map<String, dynamic> payload,
    String? joinRef,
  }) {
    if (_state != SocketState.open || _webSocket == null) {
      return null;
    }

    final ref = (_messageRef++).toString();
    final message = [
      joinRef,
      ref,
      topic,
      event,
      payload,
    ];

    final completer = Completer<Map<String, dynamic>>();
    _pendingMessages[ref] = completer;

    try {
      _webSocket!.send(jsonEncode(message));
    } catch (e) {
      _pendingMessages.remove(ref);
      completer.completeError(e);
    }

    return completer.future;
  }

  /// Handles incoming messages from the server
  void _handleMessage(String data) {
    try {
      final message = jsonDecode(data) as List;

      if (message.length < 4) {
        return;
      }

      final joinRef = message[0];
      final ref = message[1]?.toString();
      final topic = message[2]?.toString();
      final event = message[3]?.toString();
      final payload = message.length > 4
          ? message[4] as Map<String, dynamic>?
          : <String, dynamic>{};

      final messageMap = {
        'join_ref': joinRef,
        'ref': ref,
        'topic': topic,
        'event': event,
        'payload': payload ?? <String, dynamic>{},
      };

      // Handle reply messages
      if (ref != null && _pendingMessages.containsKey(ref)) {
        final completer = _pendingMessages.remove(ref);
        if (completer != null && !completer.isCompleted) {
          completer.complete(messageMap);
        }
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
}
