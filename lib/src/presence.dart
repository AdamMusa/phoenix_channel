import 'channel.dart';

typedef PresenceCallback = void Function();
typedef PresenceJoinCallback = void Function(
  String id,
  Map<String, dynamic>? current,
  Map<String, dynamic> joined,
);
typedef PresenceLeaveCallback = void Function(
  String id,
  Map<String, dynamic> current,
  Map<String, dynamic> left,
);
typedef PresenceListBy<T> = T Function(
  String id,
  Map<String, dynamic> presence,
);

/// Tracks Phoenix Presence state for a channel.
class Presence {
  final Channel channel;
  final String stateEvent;
  final String diffEvent;

  final Map<String, Map<String, dynamic>> state = {};
  final List<PresenceCallback> _syncCallbacks = [];
  final List<PresenceJoinCallback> _joinCallbacks = [];
  final List<PresenceLeaveCallback> _leaveCallbacks = [];

  Presence(
    this.channel, {
    this.stateEvent = 'presence_state',
    this.diffEvent = 'presence_diff',
  }) {
    channel.on(stateEvent, (payload) {
      syncState(_asPresenceState(payload));
      _onSync();
    });
    channel.on(diffEvent, (payload) {
      syncDiff(_asPresenceDiff(payload));
      _onSync();
    });
  }

  /// Registers a callback fired after presence state changes.
  void onSync(PresenceCallback callback) {
    _syncCallbacks.add(callback);
  }

  /// Registers a callback fired when presence metadata joins.
  void onJoin(PresenceJoinCallback callback) {
    _joinCallbacks.add(callback);
  }

  /// Registers a callback fired when presence metadata leaves.
  void onLeave(PresenceLeaveCallback callback) {
    _leaveCallbacks.add(callback);
  }

  /// Returns the current presences.
  List<T> list<T>(PresenceListBy<T> listBy) {
    return state.entries
        .map((entry) => listBy(entry.key, entry.value))
        .toList();
  }

  /// Replaces the current presence state with a full server state.
  void syncState(Map<String, Map<String, dynamic>> newState) {
    final joins = <String, Map<String, dynamic>>{};
    final leaves = <String, Map<String, dynamic>>{};

    for (final entry in newState.entries) {
      final current = state[entry.key];
      if (current == null) {
        joins[entry.key] = entry.value;
      } else {
        final joinedMetas = _differenceMetas(entry.value, current);
        if (joinedMetas.isNotEmpty) {
          joins[entry.key] = {'metas': joinedMetas};
        }
      }
    }

    for (final entry in state.entries) {
      final incoming = newState[entry.key];
      if (incoming == null) {
        leaves[entry.key] = entry.value;
      } else {
        final leftMetas = _differenceMetas(entry.value, incoming);
        if (leftMetas.isNotEmpty) {
          leaves[entry.key] = {'metas': leftMetas};
        }
      }
    }

    state
      ..clear()
      ..addAll(newState);

    _notifyJoins(joins);
    _notifyLeaves(leaves);
  }

  /// Applies a Phoenix Presence diff payload.
  void syncDiff(Map<String, Map<String, Map<String, dynamic>>> diff) {
    final joins = diff['joins'] ?? {};
    final leaves = diff['leaves'] ?? {};

    for (final entry in joins.entries) {
      final current = state[entry.key];
      final currentMetas = _metas(current);
      final joinedMetas = _metas(entry.value);
      state[entry.key] = {
        ...?current,
        ...entry.value,
        'metas': [...currentMetas, ...joinedMetas],
      };
    }

    for (final entry in leaves.entries) {
      final current = state[entry.key];
      if (current == null) {
        continue;
      }

      final refsToRemove = _metas(entry.value)
          .map((meta) => meta['phx_ref'])
          .where((ref) => ref != null)
          .toSet();
      final remainingMetas = _metas(current)
          .where((meta) => !refsToRemove.contains(meta['phx_ref']))
          .toList();

      if (remainingMetas.isEmpty) {
        state.remove(entry.key);
      } else {
        state[entry.key] = {
          ...current,
          'metas': remainingMetas,
        };
      }
    }

    _notifyJoins(joins);
    _notifyLeaves(leaves);
  }

  void _onSync() {
    for (final callback in List<PresenceCallback>.from(_syncCallbacks)) {
      callback();
    }
  }

  void _notifyJoins(Map<String, Map<String, dynamic>> joins) {
    for (final entry in joins.entries) {
      for (final callback in List<PresenceJoinCallback>.from(_joinCallbacks)) {
        callback(entry.key, state[entry.key], entry.value);
      }
    }
  }

  void _notifyLeaves(Map<String, Map<String, dynamic>> leaves) {
    for (final entry in leaves.entries) {
      final current = state[entry.key] ?? {'metas': <Map<String, dynamic>>[]};
      for (final callback
          in List<PresenceLeaveCallback>.from(_leaveCallbacks)) {
        callback(entry.key, current, entry.value);
      }
    }
  }

  List<Map<String, dynamic>> _differenceMetas(
    Map<String, dynamic> left,
    Map<String, dynamic> right,
  ) {
    final rightRefs = _metas(right)
        .map((meta) => meta['phx_ref'])
        .whereType<Object>()
        .toSet();
    return _metas(left)
        .where((meta) => !rightRefs.contains(meta['phx_ref']))
        .toList();
  }

  List<Map<String, dynamic>> _metas(Map<String, dynamic>? presence) {
    final metas = presence?['metas'];
    if (metas is List) {
      return metas
          .whereType<Map>()
          .map((meta) => Map<String, dynamic>.from(meta))
          .toList();
    }
    return [];
  }

  Map<String, Map<String, dynamic>> _asPresenceState(Object? payload) {
    if (payload is! Map) {
      return {};
    }

    return payload.map(
      (key, value) => MapEntry(
        key.toString(),
        value is Map ? Map<String, dynamic>.from(value) : <String, dynamic>{},
      ),
    );
  }

  Map<String, Map<String, Map<String, dynamic>>> _asPresenceDiff(
    Object? payload,
  ) {
    if (payload is! Map) {
      return {'joins': {}, 'leaves': {}};
    }

    return {
      'joins': _asPresenceState(payload['joins']),
      'leaves': _asPresenceState(payload['leaves']),
    };
  }
}
