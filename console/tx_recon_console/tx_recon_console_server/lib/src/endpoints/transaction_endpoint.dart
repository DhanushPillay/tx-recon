import 'package:serverpod/serverpod.dart';

import '../generated/protocol.dart';
import '../recon/console_seed.dart';

/// Read access to the reconciliation queue.
class TransactionEndpoint extends Endpoint {
  /// One page of reconciled transactions, newest first.
  Future<List<ReconTransaction>> list(
    Session session, {
    ReconStatus? status,
    int limit = 50,
    int offset = 0,
  }) async {
    await ensureSeeded(session);
    return ReconTransaction.db.find(
      session,
      where: status == null ? null : (t) => t.status.equals(status),
      orderByList: (t) => [t.transactedAt.desc(), t.id.desc()],
      limit: limit.clamp(1, 200),
      offset: offset < 0 ? 0 : offset,
    );
  }

  /// Newest exception rows across every EXCEPTION_* status.
  Future<List<ReconTransaction>> recentExceptions(
    Session session, {
    int limit = 6,
  }) async {
    await ensureSeeded(session);
    return ReconTransaction.db.find(
      session,
      where: (t) => t.status.notInSet(const {
        ReconStatus.MATCHED,
        ReconStatus.PENDING_RECONCILIATION,
      }),
      orderByList: (t) => [t.transactedAt.desc(), t.id.desc()],
      limit: limit.clamp(1, 50),
    );
  }

  Future<ReconTransaction?> detail(Session session, String txnId) async {
    await ensureSeeded(session);
    return ReconTransaction.db.findFirstRow(
      session,
      where: (t) => t.txnId.equals(txnId),
    );
  }
}
