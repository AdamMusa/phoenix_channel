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
typedef ChannelEventCallback = void Function(Map<String, dynamic> payload);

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

  ChannelStateCallback? onStateChange;
  ChannelEventCallback? onError;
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
        _params = params ?? {};

  /// Gets the topic name
  String get topic => _topic;

  /// Gets the current channel state
  ChannelState get state => _state;

  /// Checks if the channel is joined
  bool get isJoined => _state == ChannelState.joined;

  /// Joins the channel
  ///
  /// Returns a Future that completes when the join is successful or fails
  Future<Map<String, dynamic>?> join({Map<String, dynamic>? params}) async {
    if (_state == ChannelState.joined || _state == ChannelState.joining) {
      return null;
    }

    if (!_socket.isConnected) {
      await _socket.connect();
    }

    _state = ChannelState.joining;
    _updateState();

    final joinParams = <String, dynamic>{
      ..._params,
      if (params != null) ...params,
    };

    // Generate a unique join reference
    _joinRef = DateTime.now().millisecondsSinceEpoch.toString();

    final response = await _socket.push(
      topic: _topic,
      event: 'phx_join',
      payload: joinParams,
      joinRef: _joinRef,
    );

    if (response != null) {
      final status = response['payload']?['status'] as String?;

      if (status == 'ok') {
        _state = ChannelState.joined;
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
    required Map<String, dynamic> payload,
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

      // Register with the socket to receive messages for this topic:event
      _socket.on(_topic, event, (message) {
        if (message['topic'] == _topic && message['event'] == event) {
          final callbacks = _eventCallbacks[event] ?? [];
          for (final cb in callbacks) {
            cb(message['payload'] ?? {});
          }
        }
      });
    }

    _eventCallbacks[event]!.add(callback);
  }

  /// Removes a callback for a specific event on this channel
  ///
  /// [event] - The event name
  /// [callback] - The callback function to remove
  void off(String event, ChannelEventCallback callback) {
    _eventCallbacks[event]?.remove(callback);
    _socket.off(_topic, event, (message) {
      // This is a placeholder - the actual callback matching is done in on()
    });
  }

  /// Updates the channel state and triggers callbacks
  void _updateState() {
    if (onStateChange != null) {
      onStateChange!(_state);
    }
  }
}
