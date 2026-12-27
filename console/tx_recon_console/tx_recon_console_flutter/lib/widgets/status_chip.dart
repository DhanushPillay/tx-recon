// ignore: deprecated_member_use
import 'package:flutter/material.dart';
import 'package:tx_recon_console_client/tx_recon_console_client.dart';

Color statusColor(ReconStatus status) {
  return switch (status) {
    ReconStatus.MATCHED => Colors.green,
    ReconStatus.PENDING_RECONCILIATION => Colors.grey,
    _ => Colors.red,
  };
}

/// Coloured label for a reconciliation outcome.
class StatusChip extends StatelessWidget {
  const StatusChip({super.key, required this.status});

  final ReconStatus status;

  @override
  Widget build(BuildContext context) {
    final color = statusColor(status);
    return Chip(
      label: Text(status.name, style: TextStyle(color: color)),
      side: BorderSide(color: color),
      backgroundColor: color.withValues(alpha: 0.12),
    );
  }
}
