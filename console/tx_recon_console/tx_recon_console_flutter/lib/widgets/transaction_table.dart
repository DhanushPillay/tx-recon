// ignore: deprecated_member_use
import 'package:flutter/material.dart';
import 'package:tx_recon_console_client/tx_recon_console_client.dart';

import 'kpi_row.dart';
import 'status_chip.dart';

/// Tabular queue of reconciled transactions. Tap a row for detail/approval.
class TransactionTable extends StatelessWidget {
  const TransactionTable({super.key, required this.transactions, this.onTap});

  final List<ReconTransaction> transactions;
  final void Function(ReconTransaction)? onTap;

  @override
  Widget build(BuildContext context) {
    if (transactions.isEmpty) {
      return const Padding(
        padding: EdgeInsets.all(24),
        child: Text(
          'No transactions yet. Run the demo matcher or seed data first.',
        ),
      );
    }
    return SingleChildScrollView(
      scrollDirection: Axis.horizontal,
      child: DataTable(
        columns: const [
          DataColumn(label: Text('Transaction')),
          DataColumn(label: Text('Amount (Rs)')),
          DataColumn(label: Text('Settled (Rs)')),
          DataColumn(label: Text('Merchant')),
          DataColumn(label: Text('Instrument')),
          DataColumn(label: Text('Status')),
        ],
        rows: [
          for (final t in transactions)
            DataRow(
              onSelectChanged: onTap == null ? null : (_) => onTap!(t),
              cells: [
                DataCell(Text(t.txnId)),
                DataCell(Text(formatPaise(t.amountPaise))),
                DataCell(
                  Text(
                    t.settledPaise == null ? '-' : formatPaise(t.settledPaise!),
                  ),
                ),
                DataCell(Text(t.merchantId)),
                DataCell(Text(t.instrumentType)),
                DataCell(StatusChip(status: t.status)),
              ],
            ),
        ],
      ),
    );
  }
}
