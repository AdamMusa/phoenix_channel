import 'package:flutter_test/flutter_test.dart';
import 'package:phoenix_channel/phoenix_channel.dart';

void main() {
  group('JsonPhoenixSerializer', () {
    const serializer = JsonPhoenixSerializer();

    test('encodes and decodes Phoenix V2 messages', () {
      final encoded = serializer.encode([
        'join-ref',
        'ref',
        'room:lobby',
        'new_msg',
        {'body': 'hello'},
      ]);

      expect(encoded, isA<String>());
      expect(serializer.decode(encoded), [
        'join-ref',
        'ref',
        'room:lobby',
        'new_msg',
        {'body': 'hello'},
      ]);
    });

    test('rejects non-string messages', () {
      expect(
        () => serializer.decode([null, '1', 'topic', 'event', {}]),
        throwsFormatException,
      );
    });

    test('rejects JSON values that are not Phoenix message lists', () {
      expect(
        () => serializer.decode('{"topic":"room:lobby"}'),
        throwsFormatException,
      );
    });
  });
}
