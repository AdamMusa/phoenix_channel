# Phoenix Channel Flutter Package

A Flutter package for connecting to Phoenix Channels via WebSocket. This package provides a complete implementation of the Phoenix Channels client protocol, allowing you to connect to Phoenix servers and interact with channels.

## Features

- ✅ Full WebSocket connection management
- ✅ Channel join/leave functionality
- ✅ Automatic heartbeat mechanism
- ✅ Message reference tracking
- ✅ Event-based API with callbacks
- ✅ Automatic reconnection support
- ✅ Type-safe message handling

## Installation

Add this to your package's `pubspec.yaml` file:

```yaml
dependencies:
  phoenix_channel: ^1.0.0
```

## Usage

### Basic Example

```dart
import 'package:phoenix_channel/phoenix_channel.dart';

void main() async {
  // Create a socket connection
  final socket = Socket(
    url: 'ws://localhost:4000',
    path: '/mobile/websocket',
  );

  // Set up connection callbacks
  socket.onStateChange = (state) {
    print('Socket state: $state');
  };

  socket.onError = (error) {
    print('Socket error: $error');
  };

  // Connect to the server
  await socket.connect();

  // Create a channel
  final channel = Channel(
    socket: socket,
    topic: 'miami:weather',
    params: {'some': 'param'},
  );

  // Set up channel callbacks
  channel.onStateChange = (state) {
    print('Channel state: $state');
  };

  channel.onJoin = (payload) {
    print('Joined channel: $payload');
  };

  channel.onError = (payload) {
    print('Channel error: $payload');
  };

  // Join the channel
  await channel.join();

  // Listen for events
  channel.on('report_emergency', (payload) {
    print('Emergency reported: $payload');
  });

  // Send an event
  await channel.push(
    event: 'report_emergency',
    payload: {'category': 'sharknado'},
  );

  // Leave the channel when done
  await channel.leave();

  // Disconnect the socket
  socket.disconnect();
}
```

### Advanced Example

```dart
import 'package:phoenix_channel/phoenix_channel.dart';

class ChatService {
  late Socket _socket;
  late Channel _channel;

  Future<void> initialize() async {
    _socket = Socket(
      url: 'ws://localhost:4000',
      path: '/socket/websocket',
      params: {'token': 'user_token'},
    );

    // Configure reconnection
    _socket.reconnectAfterMs = 5000;
    _socket.maxReconnectAttempts = 10;
    _socket.heartbeatIntervalMs = 30000;

    _socket.onStateChange = (state) {
      print('Socket: $state');
    };

    await _socket.connect();

    _channel = Channel(
      socket: _socket,
      topic: 'room:lobby',
    );

    _channel.onJoin = (payload) {
      print('Joined room: $payload');
    };

    await _channel.join();
  }

  void sendMessage(String text) {
    _channel.push(
      event: 'new_msg',
      payload: {'body': text, 'user': 'John'},
    );
  }

  void listenForMessages(Function(Map<String, dynamic>) callback) {
    _channel.on('new_msg', callback);
  }

  Future<void> disconnect() async {
    await _channel.leave();
    _socket.disconnect();
  }
}
```

## API Reference

### Socket

The `Socket` class manages the WebSocket connection to the Phoenix server.

#### Constructor

```dart
Socket({
  required String url,
  required String path,
  Map<String, String>? params,
  Map<String, String>? headers,
  String vsn = "2.0.0",
})
```

#### Properties

- `state` - Current socket state (`SocketState`)
- `isConnected` - Whether the socket is connected (bool)
- `heartbeatIntervalMs` - Heartbeat interval in milliseconds (default: 30000)
- `reconnectAfterMs` - Reconnection delay in milliseconds (default: 5000)
- `maxReconnectAttempts` - Maximum reconnection attempts (default: 5)

#### Methods

- `Future<void> connect()` - Connect to the server
- `void disconnect()` - Disconnect from the server
- `Future<Map<String, dynamic>>? push(...)` - Send a message to the server
- `void on(String topic, String event, MessageCallback callback)` - Register a callback
- `void off(String topic, String event, MessageCallback callback)` - Remove a callback

#### Callbacks

- `onStateChange` - Called when socket state changes
- `onError` - Called when an error occurs
- `onMessage` - Called when any message is received

### Channel

The `Channel` class represents a topic subscription on a Socket.

#### Constructor

```dart
Channel({
  required Socket socket,
  required String topic,
  Map<String, dynamic>? params,
})
```

#### Properties

- `topic` - The topic name (String)
- `state` - Current channel state (`ChannelState`)
- `isJoined` - Whether the channel is joined (bool)

#### Methods

- `Future<Map<String, dynamic>?> join({Map<String, dynamic>? params})` - Join the channel
- `Future<Map<String, dynamic>?> leave()` - Leave the channel
- `Future<Map<String, dynamic>?> push({required String event, required Map<String, dynamic> payload})` - Send an event
- `void on(String event, ChannelEventCallback callback)` - Listen for an event
- `void off(String event, ChannelEventCallback callback)` - Stop listening for an event

#### Callbacks

- `onStateChange` - Called when channel state changes
- `onError` - Called when a channel error occurs
- `onJoin` - Called when successfully joined
- `onLeave` - Called when successfully left

## Message Format

The package follows the Phoenix Channels V2 protocol. Messages are sent as JSON arrays in the format:

```
[join_reference, message_reference, topic_name, event_name, payload]
```

## Special Events

The package handles three special events automatically:

1. **phx_join** - Joins a channel
2. **phx_leave** - Leaves a channel
3. **heartbeat** - Maintains the WebSocket connection (automatic)

## License

This package is licensed under the MIT License.

