import 'dart:convert';

/// Serializes and deserializes Phoenix Channel transport messages.
///
/// Phoenix messages use the array format:
/// `[joinRef, ref, topic, event, payload]`.
abstract interface class PhoenixSerializer {
  /// Encodes a Phoenix message before it is sent over the WebSocket.
  Object? encode(List<Object?> message);

  /// Decodes a WebSocket message into a Phoenix message.
  List<Object?> decode(Object? message);
}

/// The default JSON serializer used by Phoenix Channels.
class JsonPhoenixSerializer implements PhoenixSerializer {
  const JsonPhoenixSerializer();

  @override
  String encode(List<Object?> message) => jsonEncode(message);

  @override
  List<Object?> decode(Object? message) {
    if (message is! String) {
      throw FormatException(
        'JsonPhoenixSerializer expected a String message, '
        'got ${message.runtimeType}.',
      );
    }

    final decoded = jsonDecode(message);
    if (decoded is! List) {
      throw const FormatException('Phoenix message must decode to a List.');
    }

    return decoded.cast<Object?>();
  }
}
