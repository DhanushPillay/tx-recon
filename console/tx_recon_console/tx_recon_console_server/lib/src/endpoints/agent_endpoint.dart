import 'package:serverpod/serverpod.dart';

import '../agent/priority.dart';
import '../generated/protocol.dart';
import '../recon/console_seed.dart';

/// Read-only advisory views from the agent roadmap. This endpoint never
/// inserts, updates or deletes reconciliation rows.
class AgentEndpoint extends Endpoint {
  /// Deterministic review order over non-MATCHED transactions.
  Future<PriorityQueue> priority(Session session, {int limit = 25}) async {
    if (limit < 1) {
      throw ArgumentError('priority limit must be positive');
    }
    await ensureSeeded(session);
    final rows = await ReconTransaction.db.find(session);
    return buildPriorityQueue(rows, limit: limit);
  }
}
