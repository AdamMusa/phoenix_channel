import 'package:flutter_test/flutter_test.dart';
import 'package:phoenix_channel/phoenix_channel.dart';

import 'channel_test.dart';

void main() {
  group('Presence', () {
    test('syncState replaces state and reports joins/leaves', () {
      final presence = Presence(
        Channel(socket: FakeSocket(), topic: 'room:lobby'),
      );
      final joins = <String>[];
      final leaves = <String>[];

      presence.onJoin((id, current, joined) => joins.add(id));
      presence.onLeave((id, current, left) => leaves.add(id));

      presence.syncState({
        'user-1': {
          'metas': [
            {'phx_ref': 'a', 'online_at': 1}
          ],
        },
      });
      presence.syncState({
        'user-2': {
          'metas': [
            {'phx_ref': 'b', 'online_at': 2}
          ],
        },
      });

      expect(joins, ['user-1', 'user-2']);
      expect(leaves, ['user-1']);
      expect(presence.state.keys, ['user-2']);
    });

    test('syncDiff appends joined metas and removes left metas by phx_ref', () {
      final presence = Presence(
        Channel(socket: FakeSocket(), topic: 'room:lobby'),
      );

      presence.syncState({
        'user-1': {
          'metas': [
            {'phx_ref': 'a'},
          ],
        },
      });

      presence.syncDiff({
        'joins': {
          'user-1': {
            'metas': [
              {'phx_ref': 'b'},
            ],
          },
        },
        'leaves': {},
      });

      expect(presence.state['user-1']?['metas'], [
        {'phx_ref': 'a'},
        {'phx_ref': 'b'},
      ]);

      presence.syncDiff({
        'joins': {},
        'leaves': {
          'user-1': {
            'metas': [
              {'phx_ref': 'a'},
            ],
          },
        },
      });

      expect(presence.state['user-1']?['metas'], [
        {'phx_ref': 'b'},
      ]);
    });

    test('list projects presence state', () {
      final presence = Presence(
        Channel(socket: FakeSocket(), topic: 'room:lobby'),
      );

      presence.syncState({
        'user-1': {
          'metas': [
            {'phx_ref': 'a'},
          ],
        },
      });

      expect(
        presence.list((id, presence) => '$id:${presence['metas'].length}'),
        ['user-1:1'],
      );
    });

    test('channel events trigger sync callbacks', () {
      final socket = FakeSocket();
      final channel = Channel(socket: socket, topic: 'room:lobby');
      final presence = Presence(channel);
      var syncCount = 0;

      presence.onSync(() => syncCount++);
      socket.emit('room:lobby', 'presence_state', {
        'user-1': {
          'metas': [
            {'phx_ref': 'a'},
          ],
        },
      });
      socket.emit('room:lobby', 'presence_diff', {
        'joins': {
          'user-2': {
            'metas': [
              {'phx_ref': 'b'},
            ],
          },
        },
        'leaves': {},
      });

      expect(syncCount, 2);
      expect(presence.state.keys, ['user-1', 'user-2']);
    });
  });
}
