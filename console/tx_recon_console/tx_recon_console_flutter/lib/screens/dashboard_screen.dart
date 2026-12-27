// ignore: deprecated_member_use
import 'package:flutter/material.dart';
import 'package:tx_recon_console_client/tx_recon_console_client.dart';

import '../widgets/kpi_row.dart';
import '../widgets/transaction_table.dart';

/// KPI summary plus the most recent exceptions queue.
class DashboardScreen extends StatefulWidget {
  const DashboardScreen({
    super.key,
    required this.loadSummary,
    required this.loadExceptions,
  });

  final Future<DashboardSummary> Function() loadSummary;
  final Future<List<ReconTransaction>> Function() loadExceptions;

  @override
  State<DashboardScreen> createState() => _DashboardScreenState();
}

class _DashboardScreenState extends State<DashboardScreen> {
  DashboardSummary? _summary;
  List<ReconTransaction> _exceptions = const [];
  String? _error;

  @override
  void initState() {
    super.initState();
    _load();
  }

  Future<void> _load() async {
    try {
      final results = await Future.wait([
        widget.loadSummary(),
        widget.loadExceptions(),
      ]);
      if (!mounted) return;
      setState(() {
        _summary = results[0] as DashboardSummary;
        _exceptions = results[1] as List<ReconTransaction>;
        _error = null;
      });
    } catch (e) {
      if (mounted) setState(() => _error = '$e');
    }
  }

  @override
  Widget build(BuildContext context) {
    if (_error != null) {
      return Center(
        child: Column(
          mainAxisSize: MainAxisSize.min,
          children: [
            Text('Could not load dashboard: $_error'),
            const SizedBox(height: 12),
            FilledButton(onPressed: _load, child: const Text('Retry')),
          ],
        ),
      );
    }
    if (_summary == null) {
      return const Center(child: CircularProgressIndicator());
    }
    return RefreshIndicator(
      onRefresh: _load,
      child: ListView(
        padding: const EdgeInsets.all(16),
        children: [
          Text(
            'Reconciliation overview',
            style: Theme.of(context).textTheme.headlineSmall,
          ),
          const SizedBox(height: 16),
          KpiRow(summary: _summary!),
          const SizedBox(height: 24),
          Text(
            'Latest exceptions',
            style: Theme.of(context).textTheme.titleMedium,
          ),
          TransactionTable(transactions: _exceptions),
        ],
      ),
    );
  }
}
