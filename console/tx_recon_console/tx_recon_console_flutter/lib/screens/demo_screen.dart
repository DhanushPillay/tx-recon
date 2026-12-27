// ignore: deprecated_member_use
import 'package:flutter/material.dart';
import 'package:tx_recon_console_client/tx_recon_console_client.dart';

import '../widgets/kpi_row.dart';

const sampleCsv = '''transaction_id,settled_amount_paise,currency
tx_0000001,24816,INR
ghost,5000,INR''';

/// Paste a settlement CSV; the server runs the same fee math as the
/// pipeline (integer paise, tolerance from the rate card) and classifies
/// every row. Uploads are capped server-side at 400 KiB.
class DemoScreen extends StatefulWidget {
  const DemoScreen({super.key, required this.runDemo});

  final Future<DashboardSummary> Function(String settlementCsv) runDemo;

  @override
  State<DemoScreen> createState() => _DemoScreenState();
}

class _DemoScreenState extends State<DemoScreen> {
  final _controller = TextEditingController();
  DashboardSummary? _result;
  String? _error;
  bool _busy = false;

  @override
  void dispose() {
    _controller.dispose();
    super.dispose();
  }

  Future<void> _run() async {
    setState(() {
      _busy = true;
      _error = null;
    });
    try {
      final result = await widget.runDemo(_controller.text);
      if (mounted) setState(() => _result = result);
    } catch (e) {
      if (mounted) setState(() => _error = '$e');
    } finally {
      if (mounted) setState(() => _busy = false);
    }
  }

  @override
  Widget build(BuildContext context) {
    final empty = _controller.text.trim().isEmpty;
    return ListView(
      padding: const EdgeInsets.all(16),
      children: [
        Text('Demo matcher', style: Theme.of(context).textTheme.headlineSmall),
        const SizedBox(height: 8),
        const Text(
          'Required columns: transaction_id, settled_amount_paise, currency. '
          'Amounts are integer paise (e.g. 97640) or exact decimal rupees (976.40).',
        ),
        const SizedBox(height: 12),
        TextField(
          controller: _controller,
          maxLines: 10,
          decoration: const InputDecoration(
            labelText: 'Settlement CSV',
            border: OutlineInputBorder(),
          ),
          onChanged: (_) => setState(() {}),
        ),
        const SizedBox(height: 12),
        Row(
          children: [
            FilledButton(
              onPressed: (empty || _busy) ? null : _run,
              child: Text(_busy ? 'Running...' : 'Run demo'),
            ),
            const SizedBox(width: 12),
            OutlinedButton(
              onPressed: () => setState(() => _controller.text = sampleCsv),
              child: const Text('Load sample'),
            ),
          ],
        ),
        if (_error != null)
          Padding(
            padding: const EdgeInsets.only(top: 12),
            child: Text('Failed: $_error'),
          ),
        if (_result != null) ...[
          const SizedBox(height: 24),
          const Text('Resulting queue summary:'),
          const SizedBox(height: 8),
          KpiRow(summary: _result!),
        ],
      ],
    );
  }
}
