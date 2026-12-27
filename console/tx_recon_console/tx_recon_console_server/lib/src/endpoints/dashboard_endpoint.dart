import 'package:serverpod/serverpod.dart';

import '../generated/protocol.dart';
import '../recon/console_seed.dart';

/// KPI summary for the reconciliation dashboard.
class DashboardEndpoint extends Endpoint {
  Future<DashboardSummary> summary(Session session) async {
    await ensureSeeded(session);
    return summarize(await ReconTransaction.db.find(session));
  }

  /// Row counts per reconciliation status, busiest first.
  Future<List<StatusCount>> breakdown(Session session) async {
    await ensureSeeded(session);
    return countByStatus(await ReconTransaction.db.find(session));
  }
}
