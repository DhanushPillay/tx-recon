// ignore: deprecated_member_use
import 'package:flutter/material.dart';
import 'package:tx_recon_console_client/tx_recon_console_client.dart';

/// Formats integer paise as rupees with two decimals, e.g. Rs 976.40.
String formatPaise(int paise) {
  final sign = paise < 0 ? '-' : '';
  final abs = paise.abs();
  return '$sign${(abs / 100).toStringAsFixed(2)}';
}

/// The four headline numbers from the reconciliation mart.
class KpiRow extends StatelessWidget {
  const KpiRow({super.key, required this.summary});

  final DashboardSummary summary;

  @override
  Widget build(BuildContext context) {
    return Wrap(
      spacing: 12,
      runSpacing: 12,
      children: [
        _card(
          context,
          'Match rate',
          '${(summary.matchRate * 100).toStringAsFixed(1)}%',
        ),
        _card(context, 'Matched', '${summary.matched}'),
        _card(context, 'Exceptions', '${summary.exceptions}'),
        _card(context, 'Residual (Rs)', formatPaise(summary.residualPaise)),
      ],
    );
  }

  Widget _card(BuildContext context, String label, String value) {
    return SizedBox(
      width: 180,
      child: Card(
        child: Padding(
          padding: const EdgeInsets.all(16),
          child: Column(
            crossAxisAlignment: CrossAxisAlignment.start,
            children: [
              Text(label, style: Theme.of(context).textTheme.labelMedium),
              const SizedBox(height: 8),
              Text(value, style: Theme.of(context).textTheme.headlineSmall),
            ],
          ),
        ),
      ),
    );
  }
}
