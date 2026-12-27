import 'package:serverpod/serverpod.dart';

import '../generated/protocol.dart';

/// Maker-checker approvals recorded for the audit trail.
class ApprovalEndpoint extends Endpoint {
  /// Records an approval for [txnId]. The reconciliation status is left as
  /// the matcher set it; the approval is an audit entry, not a re-match.
  Future<ApprovalLog> approve(
    Session session,
    String txnId,
    String reason,
  ) async {
    final trimmed = reason.trim();
    if (trimmed.isEmpty) throw ArgumentError('reason must not be empty');
    final transaction = await ReconTransaction.db.findFirstRow(
      session,
      where: (t) => t.txnId.equals(txnId),
    );
    if (transaction == null) throw ArgumentError('unknown transaction: $txnId');
    return ApprovalLog.db.insertRow(
      session,
      ApprovalLog(
        txnId: txnId,
        reason: trimmed,
        approvedAt: DateTime.now().toUtc(),
      ),
    );
  }

  Future<List<ApprovalLog>> history(Session session, String txnId) async {
    return ApprovalLog.db.find(
      session,
      where: (t) => t.txnId.equals(txnId),
      orderByList: (t) => [t.approvedAt.desc()],
    );
  }
}
