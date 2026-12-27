// ignore: deprecated_member_use
import 'package:flutter/material.dart';
import 'package:tx_recon_console_client/tx_recon_console_client.dart';

import '../theme.dart';

/// Short human label for a pipeline status.
String statusLabel(ReconStatus status) => switch (status) {
  ReconStatus.MATCHED => 'Matched',
  ReconStatus.PENDING_RECONCILIATION => 'Pending',
  ReconStatus.EXCEPTION_FEE_MISMATCH => 'Fee mismatch',
  ReconStatus.EXCEPTION_MISSING_WEBHOOK => 'Missing webhook',
  ReconStatus.EXCEPTION_MISSING_BANK_STATEMENT => 'Missing bank statement',
  ReconStatus.EXCEPTION_DUPLICATE_SETTLEMENT => 'Duplicate settlement',
  ReconStatus.EXCEPTION_DUPLICATE_WEBHOOK => 'Duplicate webhook',
  ReconStatus.EXCEPTION_INVALID => 'Invalid amount',
  ReconStatus.EXCEPTION_CURRENCY_MISMATCH => 'Currency mismatch',
  ReconStatus.EXCEPTION_LATE_UNRESOLVED => 'Late, unresolved',
  ReconStatus.EXCEPTION_REVERSAL => 'Reversal',
};

/// Semantic colour: matches succeed, late items warn, other exceptions fail.
Color statusColor(ReconStatus status) => switch (status) {
  ReconStatus.MATCHED => ConsoleColors.success,
  ReconStatus.PENDING_RECONCILIATION => ConsoleColors.textMuted,
  ReconStatus.EXCEPTION_LATE_UNRESOLVED => ConsoleColors.warning,
  _ => ConsoleColors.danger,
};

/// Coloured label for a reconciliation outcome. Hover shows the raw code.
class StatusChip extends StatelessWidget {
  const StatusChip({super.key, required this.status});

  final ReconStatus status;

  @override
  Widget build(BuildContext context) {
    final color = statusColor(status);
    return Tooltip(
      message: status.name,
      child: Container(
        padding: const EdgeInsets.symmetric(horizontal: 8, vertical: 4),
        decoration: BoxDecoration(
          color: color.withValues(alpha: 0.12),
          borderRadius: BorderRadius.circular(6),
          border: Border.all(color: color.withValues(alpha: 0.32)),
        ),
        child: Row(
          mainAxisSize: MainAxisSize.min,
          children: [
            Container(
              width: 6,
              height: 6,
              decoration: BoxDecoration(color: color, shape: BoxShape.circle),
            ),
            const SizedBox(width: 6),
            Flexible(
              child: Text(
                statusLabel(status),
                overflow: TextOverflow.ellipsis,
                style: TextStyle(
                  color: color,
                  fontSize: 12,
                  fontWeight: FontWeight.w600,
                  height: 1.2,
                ),
              ),
            ),
          ],
        ),
      ),
    );
  }
}
