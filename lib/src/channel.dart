import 'dart:async';
import 'socket.dart';

/// Represents the state of a Channel
enum ChannelState {
  closed,
  errored,
  joined,
  joining,
  leaving,
}

/// Callback function type for channel events
typedef ChannelEventCallback = void Function(Object? payload);

/// Callback function type for channel state changes
typedef ChannelStateCallback = void Function(ChannelState state);

/// A Channel represents a topic subscription on a Socket
class Channel {
  final Socket _socket;
  final String _topic;
  final Map<String, dynamic> _params;

  String? _joinRef;
  ChannelState _state = ChannelState.closed;
  final Map<String, List<ChannelEventCallback>> _eventCallbacks = {};
  final Map<String, MessageCallback> _socketCallbacks = {};
  late final void Function() _socketOpenCallback;
  late final void Function() _socketCloseCallback;
  late final void Function() _duplicateCloseCallback;
  bool _wantsToBeJoined = false;
  bool _isRejoining = false;
  Timer? _rejoinTimer;
  int _rejoinAttempts = 0;

  ChannelStateCallback? onStateChange;
  ChannelEventCallback? onError;
  ChannelEventCallback? onClose;
  ChannelEventCallback? onJoin;
  ChannelEventCallback? onLeave;

  /// Creates a new Channel instance
  ///
  /// [socket] - The Socket instance to use
  /// [topic] - The topic name (e.g., "miami:weather")
  /// [params] - Optional parameters to send when joining
  Channel({
    required Socket socket,
    required String topic,
    Map<String, dynamic>? params,
  })  : _socket = socket,
        _topic = topic,
        _params = params ?? {} {
    _socketOpenCallback = _handleSocketOpen;
    _socketCloseCallback = _handleSocketClose;
    _duplicateCloseCallback = _handleDuplicateJoin;
    _socket.registerChannel(_topic, _duplicateCloseCallback);
    _socket.onOpen(_socketOpenCallback);
    _socket.onClose(_socketCloseCallback);
    _registerLifecycleCallback('phx_error');
    _registerLifecycleCallback('phx_close');
  }

  /// Gets the topic name
  String get topic => _topic;

  /// Gets the current channel state
  ChannelState get state => _state;

  /// Checks if the channel is joined
  bool get isJoined => _state == ChannelState.joined;

  /// Joins the channel
  ///
  /// Returns a Future that completes when the join is successful or fails
  Future<Map<String, dynamic>?> join({
    Map<String, dynamic>? params,
    int? timeoutMs,
  }) async {
    if (_state == ChannelState.joined || _state == ChannelState.joining) {
      return null;
    }

    if (!_socket.isConnected) {
      await _socket.connect();
    }

    _state = ChannelState.joining;
    _updateState();
    _wantsToBeJoined = true;

    final joinParams = <String, dynamic>{
      ..._params,
      if (params != null) ...params,
    };

    _joinRef = _socket.makeRef();

    final response = await _socket.push(
      topic: _topic,
      event: 'phx_join',
      payload: joinParams,
      joinRef: _joinRef,
      timeoutMs: timeoutMs,
    );

    if (response != null) {
      final status = response['payload']?['status'] as String?;

      if (status == 'ok') {
        _state = ChannelState.joined;
        _rejoinAttempts = 0;
        _updateState();
        if (onJoin != null) {
          onJoin!(response['payload'] ?? {});
        }
      } else {
        _state = ChannelState.errored;
        _updateState();
        if (onError != null) {
          onError!(response['payload'] ?? {});
        }
      }
    } else {
      _state = ChannelState.errored;
      _updateState();
    }

    return response;
  }

  /// Leaves the channel
  ///
  /// Returns a Future that completes when the leave is successful
  Future<Map<String, dynamic>?> leave() async {
    if (_state == ChannelState.closed || _state == ChannelState.leaving) {
      return null;
    }

    _state = ChannelState.leaving;
    _updateState();
    _wantsToBeJoined = false;
    _stopRejoinTimer();
    _socket.unregisterChannel(_topic, _duplicateCloseCallback);

    final response = await _socket.push(
      topic: _topic,
      event: 'phx_leave',
      payload: {},
      joinRef:
          null, // join_reference should be null for phx_leave per Phoenix spec
    );

    _state = ChannelState.closed;
    _updateState();
    _joinRef = null;
    _eventCallbacks.clear();

    if (onLeave != null) {
      onLeave!(response?['payload'] ?? {});
    }

    return response;
  }

  /// Sends an event to the channel
  ///
  /// [event] - The event name (e.g., "report_emergency")
  /// [payload] - The payload to send
  ///
  /// Returns a Future that completes with the server's reply
  Future<Map<String, dynamic>?> push({
    required String event,
    Object? payload,
    int? timeoutMs,
  }) async {
    if (_state != ChannelState.joined) {
      return null;
    }

    final result = await _socket.push(
      topic: _topic,
      event: event,
      payload: payload,
      joinRef:
          null, // join_reference should be null for custom events per Phoenix spec
      timeoutMs: timeoutMs,
    );
    return result;
  }

  /// Registers a callback for a specific event on this channel
  ///
  /// [event] - The event name to listen for
  /// [callback] - The callback function to call when the event is received
  void on(String event, ChannelEventCallback callback) {
    if (!_eventCallbacks.containsKey(event)) {
      _eventCallbacks[event] = [];
      _registerSocketCallback(event);
    }

    _eventCallbacks[event]!.add(callback);
  }

  /// Removes a callback for a specific event on this channel
  ///
  /// [event] - The event name
  /// [callback] - The callback function to remove
  void off(String event, ChannelEventCallback callback) {
    _eventCallbacks[event]?.remove(callback);
    if (_eventCallbacks[event]?.isEmpty ?? false) {
      _eventCallbacks.remove(event);
      final socketCallback = _socketCallbacks.remove(event);
      if (socketCallback != null) {
        _socket.off(_topic, event, socketCallback);
      }
    }
  }

  /// Removes all listeners and socket hooks for this channel.
  void dispose() {
    _wantsToBeJoined = false;
    _stopRejoinTimer();
    _socket.offOpen(_socketOpenCallback);
    _socket.offClose(_socketCloseCallback);
    _socket.unregisterChannel(_topic, _duplicateCloseCallback);
    for (final entry in _socketCallbacks.entries) {
      _socket.off(_topic, entry.key, entry.value);
    }
    _socketCallbacks.clear();
    _eventCallbacks.clear();
  }

  void _registerSocketCallback(String event) {
    if (_socketCallbacks.containsKey(event)) {
      return;
    }

    final socketCallback = (Map<String, dynamic> message) {
      if (message['topic'] == _topic && message['event'] == event) {
        final callbacks = _eventCallbacks[event] ?? [];
        for (final cb in List<ChannelEventCallback>.from(callbacks)) {
          cb(message['payload']);
        }
      }
    };

    _socketCallbacks[event] = socketCallback;
    _socket.on(_topic, event, socketCallback);
  }

  void _registerLifecycleCallback(String event) {
    final socketCallback = (Map<String, dynamic> message) {
      if (message['topic'] != _topic || message['event'] != event) {
        return;
      }

      if (event == 'phx_error') {
        _state = ChannelState.errored;
        _updateState();
        if (onError != null) {
          onError!(message['payload']);
        }
        _dispatchEventCallbacks(event, message['payload']);
        _scheduleRejoin();
      } else if (event == 'phx_close') {
        _state = ChannelState.closed;
        _updateState();
        if (onClose != null) {
          onClose!(message['payload']);
        }
        _dispatchEventCallbacks(event, message['payload']);
      }
    };

    _socketCallbacks[event] = socketCallback;
    _socket.on(_topic, event, socketCallback);
  }

  void _handleSocketOpen() {
    if (_wantsToBeJoined && _state != ChannelState.joined) {
      _scheduleRejoin(immediate: true);
    }
  }

  void _handleSocketClose() {
    if (_wantsToBeJoined) {
      _state = ChannelState.errored;
      _updateState();
    }
  }

  void _handleDuplicateJoin() {
    _wantsToBeJoined = false;
    _stopRejoinTimer();
    _state = ChannelState.closed;
    _updateState();
    if (onClose != null) {
      onClose!(const {'reason': 'duplicate_join'});
    }
  }

  void _dispatchEventCallbacks(String event, Object? payload) {
    final callbacks = _eventCallbacks[event] ?? [];
    for (final callback in List<ChannelEventCallback>.from(callbacks)) {
      callback(payload);
    }
  }

  void _scheduleRejoin({bool immediate = false}) {
    if (!_wantsToBeJoined || _isRejoining) {
      return;
    }

    _stopRejoinTimer();
    final delay = immediate
        ? Duration.zero
        : Duration(milliseconds: _rejoinDelayMs(_rejoinAttempts++));
    _rejoinTimer = Timer(delay, () async {
      if (!_wantsToBeJoined || !_socket.isConnected) {
        return;
      }

      _isRejoining = true;
      try {
        await join();
      } finally {
        _isRejoining = false;
      }
    });
  }

  int _rejoinDelayMs(int attempts) {
    const delays = [1000, 5000, 10000];
    if (attempts < delays.length) {
      return delays[attempts];
    }
    return 10000;
  }

  void _stopRejoinTimer() {
    _rejoinTimer?.cancel();
    _rejoinTimer = null;
  }

  /// Updates the channel state and triggers callbacks
  void _updateState() {
    if (onStateChange != null) {
      onStateChange!(_state);
    }
  }
}
