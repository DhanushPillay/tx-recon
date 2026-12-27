import 'dart:convert';

// ignore: deprecated_member_use
import 'package:flutter/material.dart';
import 'package:tx_recon_console_client/tx_recon_console_client.dart';

import '../theme.dart';
import '../widgets/kpi_row.dart';
import '../widgets/page_header.dart';

/// Upload guard below the Serverpod Cloud 512 KiB request cap.
const int demoUploadLimitBytes = 400 * 1024;

/// Sample settlement CSV: one match against seeded tx_0000001 and one
/// unknown transaction id. Also used as the input hint.
const String sampleCsv =
    'transaction_id,settled_amount_paise,currency\n'
    'tx_0000001,24816,INR\n'
    'ghost,5000,INR';

/// Demo matcher: paste a settlement CSV, let the server classify it in Dart.
class DemoScreen extends StatefulWidget {
  const DemoScreen({super.key, required this.runDemo, this.onOpenExceptions});

  final Future<DashboardSummary> Function(String settlementCsv) runDemo;
  final VoidCallback? onOpenExceptions;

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
    final text = _controller.text;
    if (text.trim().isEmpty || _busy) return;
    final bytes = utf8.encode(text).length;
    if (bytes > demoUploadLimitBytes) {
      setState(() {
        _error =
            'CSV is ${(bytes / 1024).toStringAsFixed(1)} KiB, above the '
            '400 KiB upload limit.';
        _result = null;
      });
      return;
    }
    setState(() {
      _busy = true;
      _error = null;
    });
    try {
      final result = await widget.runDemo(text);
      if (mounted) setState(() => _result = result);
    } catch (e) {
      if (mounted) {
        setState(() {
          _error = '$e';
          _result = null;
        });
      }
    } finally {
      if (mounted) setState(() => _busy = false);
    }
  }

  @override
  Widget build(BuildContext context) {
    final empty = _controller.text.trim().isEmpty;
    final bytes = utf8.encode(_controller.text).length;
    final overLimit = bytes > demoUploadLimitBytes;
    return SingleChildScrollView(
      padding: consolePagePadding(context),
      child: Center(
        child: ConstrainedBox(
          constraints: const BoxConstraints(maxWidth: 1200),
          child: Column(
            crossAxisAlignment: CrossAxisAlignment.start,
            children: [
              const PageHeader(
                title: 'Demo matcher',
                subtitle:
                    'Paste a settlement CSV. The server re-runs the pipeline '
                    'fee math in Dart and classifies each row against the '
                    'stored webhooks.',
              ),
              const SizedBox(height: 20),
              LayoutBuilder(
                builder: (context, constraints) {
                  final editor = _editorCard(
                    empty: empty,
                    bytes: bytes,
                    overLimit: overLimit,
                  );
                  final side = Column(
                    children: [
                      _howItWorksCard(),
                      const SizedBox(height: 16),
                      _resultCard(),
                    ],
                  );
                  if (constraints.maxWidth >= 980) {
                    return Row(
                      crossAxisAlignment: CrossAxisAlignment.start,
                      children: [
                        Expanded(flex: 6, child: editor),
                        const SizedBox(width: 20),
                        Expanded(flex: 5, child: side),
                      ],
                    );
                  }
                  return Column(
                    children: [
                      editor,
                      const SizedBox(height: 20),
                      side,
                    ],
                  );
                },
              ),
            ],
          ),
        ),
      ),
    );
  }

  Widget _editorCard({
    required bool empty,
    required int bytes,
    required bool overLimit,
  }) {
    return Card(
      child: Padding(
        padding: const EdgeInsets.all(20),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            Row(
              children: [
                const Expanded(
                  child: Text(
                    'Settlement CSV',
                    style: TextStyle(fontSize: 16, fontWeight: FontWeight.w600),
                  ),
                ),
                Text(
                  '${(bytes / 1024).toStringAsFixed(1)} / 400 KiB',
                  style: TextStyle(
                    fontSize: 12,
                    color: overLimit
                        ? ConsoleColors.danger
                        : ConsoleColors.textMuted,
                  ),
                ),
              ],
            ),
            const SizedBox(height: 6),
            const Text(
              'Required columns: transaction_id, settled_amount_paise, currency. '
              'Amounts are integer paise (97640) or exact decimal rupees '
              '(976.40).',
              style: TextStyle(
                fontSize: 13,
                color: ConsoleColors.textMuted,
                height: 1.4,
              ),
            ),
            const SizedBox(height: 12),
            TextField(
              controller: _controller,
              minLines: 8,
              maxLines: 14,
              keyboardType: TextInputType.multiline,
              style: const TextStyle(fontSize: 13, height: 1.45),
              decoration: const InputDecoration(
                hintText: sampleCsv,
                hintMaxLines: 3,
              ),
              onChanged: (_) => setState(() {}),
            ),
            const SizedBox(height: 12),
            Wrap(
              spacing: 10,
              runSpacing: 10,
              crossAxisAlignment: WrapCrossAlignment.center,
              children: [
                FilledButton(
                  onPressed: (empty || _busy) ? null : _run,
                  child: _busy
                      ? const Row(
                          mainAxisSize: MainAxisSize.min,
                          children: [
                            SizedBox(
                              width: 16,
                              height: 16,
                              child: CircularProgressIndicator(
                                strokeWidth: 2,
                                color: ConsoleColors.onAccent,
                              ),
                            ),
                            SizedBox(width: 8),
                            Text('Running…'),
                          ],
                        )
                      : const Text('Run demo'),
                ),
                OutlinedButton(
                  onPressed: _busy
                      ? null
                      : () => setState(() => _controller.text = sampleCsv),
                  child: const Text('Load sample'),
                ),
                TextButton(
                  onPressed: (empty || _busy)
                      ? null
                      : () => setState(() {
                          _controller.clear();
                          _result = null;
                          _error = null;
                        }),
                  child: const Text('Clear'),
                ),
              ],
            ),
            const SizedBox(height: 10),
            const Text(
              'Load sample inserts two rows: a match against seeded transaction '
              'tx_0000001 and an unknown transaction ghost.',
              style: TextStyle(
                fontSize: 12,
                color: ConsoleColors.textMuted,
                height: 1.4,
              ),
            ),
          ],
        ),
      ),
    );
  }

  Widget _howItWorksCard() {
    return const Card(
      child: Padding(
        padding: EdgeInsets.all(20),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            Text(
              'How a row is classified',
              style: TextStyle(fontSize: 16, fontWeight: FontWeight.w600),
            ),
            SizedBox(height: 12),
            _Step(
              number: 1,
              title: 'Parse',
              body:
                  'Each row is read in paise; two-decimal rupees are converted exactly.',
            ),
            _Step(
              number: 2,
              title: 'Look up the webhook',
              body: 'Unknown transaction ids are marked Missing webhook.',
            ),
            _Step(
              number: 3,
              title: 'Compute the fee',
              body:
                  'MDR = round(amount × MDR bps); GST = round(MDR × 18%); '
                  'net = amount − MDR − GST.',
            ),
            _Step(
              number: 4,
              title: 'Classify',
              body:
                  'Settled must equal expected net within the rate card '
                  'tolerance; duplicates and non-INR rows fail first.',
            ),
            _Step(
              number: 5,
              title: 'Upsert',
              body:
                  'Demo rows overwrite the stored row for the same transaction '
                  'id and count toward the queue summary.',
              last: true,
            ),
          ],
        ),
      ),
    );
  }

  Widget _resultCard() {
    final result = _result;
    final error = _error;
    return Card(
      child: Padding(
        padding: const EdgeInsets.all(20),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            const Text(
              'Run result',
              style: TextStyle(fontSize: 16, fontWeight: FontWeight.w600),
            ),
            const SizedBox(height: 12),
            if (error != null)
              _errorBox(error)
            else if (result != null) ...[
              KpiRow(summary: result),
              const SizedBox(height: 10),
              const Text(
                'Demo rows were upserted into the queue. They count toward '
                'these totals immediately.',
                style: TextStyle(
                  fontSize: 12.5,
                  color: ConsoleColors.textMuted,
                  height: 1.4,
                ),
              ),
              if (widget.onOpenExceptions != null)
                Align(
                  alignment: Alignment.centerLeft,
                  child: TextButton(
                    onPressed: widget.onOpenExceptions,
                    child: const Text('Open exception queue'),
                  ),
                ),
            ] else
              const Text(
                'Run the sample or paste your own CSV to see the queue summary '
                'here.',
                style: TextStyle(
                  fontSize: 13,
                  color: ConsoleColors.textMuted,
                  height: 1.4,
                ),
              ),
          ],
        ),
      ),
    );
  }

  Widget _errorBox(String message) {
    return Container(
      width: double.infinity,
      padding: const EdgeInsets.all(14),
      decoration: BoxDecoration(
        color: ConsoleColors.danger.withValues(alpha: 0.08),
        borderRadius: BorderRadius.circular(8),
        border: Border.all(color: ConsoleColors.danger.withValues(alpha: 0.35)),
      ),
      child: Column(
        crossAxisAlignment: CrossAxisAlignment.start,
        children: [
          const Row(
            children: [
              Icon(Icons.error_outline, size: 18, color: ConsoleColors.danger),
              SizedBox(width: 8),
              Expanded(
                child: Text(
                  "Couldn't run the demo",
                  style: TextStyle(
                    fontSize: 13.5,
                    fontWeight: FontWeight.w600,
                    color: ConsoleColors.danger,
                  ),
                ),
              ),
            ],
          ),
          const SizedBox(height: 6),
          Text(
            message,
            style: const TextStyle(
              fontSize: 12.5,
              color: ConsoleColors.text,
              height: 1.35,
            ),
          ),
          const SizedBox(height: 4),
          const Text(
            'Check that the CSV has transaction_id, settled_amount_paise and '
            'currency columns.',
            style: TextStyle(
              fontSize: 12,
              color: ConsoleColors.textMuted,
              height: 1.35,
            ),
          ),
        ],
      ),
    );
  }
}

class _Step extends StatelessWidget {
  const _Step({
    required this.number,
    required this.title,
    required this.body,
    this.last = false,
  });

  final int number;
  final String title;
  final String body;
  final bool last;

  @override
  Widget build(BuildContext context) {
    return Padding(
      padding: EdgeInsets.only(bottom: last ? 0 : 12),
      child: Row(
        crossAxisAlignment: CrossAxisAlignment.start,
        children: [
          Container(
            width: 22,
            height: 22,
            alignment: Alignment.center,
            decoration: BoxDecoration(
              color: ConsoleColors.surfaceRaised,
              shape: BoxShape.circle,
              border: Border.all(color: ConsoleColors.border),
            ),
            child: Text(
              '$number',
              style: const TextStyle(
                fontSize: 11,
                fontWeight: FontWeight.w600,
                color: ConsoleColors.textMuted,
              ),
            ),
          ),
          const SizedBox(width: 10),
          Expanded(
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                Text(
                  title,
                  style: const TextStyle(
                    fontSize: 13,
                    fontWeight: FontWeight.w600,
                  ),
                ),
                const SizedBox(height: 2),
                Text(
                  body,
                  style: const TextStyle(
                    fontSize: 12.5,
                    color: ConsoleColors.textMuted,
                    height: 1.35,
                  ),
                ),
              ],
            ),
          ),
        ],
      ),
    );
  }
}
