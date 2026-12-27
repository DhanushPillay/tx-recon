// ignore: deprecated_member_use
import 'package:flutter/material.dart';

import '../theme.dart';

/// Maker-checker reason capture. The approval is an audit entry only; the
/// reconciliation status is never changed from this dialog.
class ApproveDialog extends StatefulWidget {
  const ApproveDialog({
    super.key,
    required this.txnId,
    required this.onApprove,
  });

  final String txnId;
  final Future<void> Function(String reason) onApprove;

  @override
  State<ApproveDialog> createState() => _ApproveDialogState();
}

class _ApproveDialogState extends State<ApproveDialog> {
  final _controller = TextEditingController();
  bool _busy = false;
  String? _error;

  @override
  void dispose() {
    _controller.dispose();
    super.dispose();
  }

  Future<void> _submit() async {
    final reason = _controller.text.trim();
    if (reason.isEmpty || _busy) return;
    setState(() {
      _busy = true;
      _error = null;
    });
    try {
      await widget.onApprove(reason);
      if (mounted) Navigator.of(context).pop(true);
    } catch (e) {
      if (mounted) {
        setState(() {
          _error = '$e';
          _busy = false;
        });
      }
    }
  }

  @override
  Widget build(BuildContext context) {
    final canSubmit = _controller.text.trim().isNotEmpty && !_busy;
    return AlertDialog(
      title: const Text('Record approval'),
      content: SizedBox(
        width: 420,
        child: Column(
          mainAxisSize: MainAxisSize.min,
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            Text(
              widget.txnId,
              style: const TextStyle(fontSize: 14, fontWeight: FontWeight.w600),
            ),
            const SizedBox(height: 6),
            const Text(
              'Adds an audit entry with your reason. The reconciliation status '
              'does not change.',
              style: TextStyle(
                fontSize: 13,
                color: ConsoleColors.textMuted,
                height: 1.4,
              ),
            ),
            const SizedBox(height: 14),
            TextField(
              controller: _controller,
              autofocus: true,
              minLines: 2,
              maxLines: 4,
              textInputAction: TextInputAction.done,
              decoration: const InputDecoration(
                labelText: 'Reason (required)',
                hintText: 'e.g. checked against bank statement',
              ),
              onChanged: (_) => setState(() {}),
              onSubmitted: (_) => _submit(),
            ),
            if (_error != null)
              Padding(
                padding: const EdgeInsets.only(top: 10),
                child: Text(
                  'Approval failed: $_error',
                  style: const TextStyle(
                    fontSize: 13,
                    color: ConsoleColors.danger,
                    height: 1.35,
                  ),
                ),
              ),
          ],
        ),
      ),
      actions: [
        TextButton(
          onPressed: _busy ? null : () => Navigator.of(context).pop(false),
          child: const Text('Cancel'),
        ),
        FilledButton(
          onPressed: canSubmit ? _submit : null,
          child: _busy
              ? const SizedBox(
                  width: 16,
                  height: 16,
                  child: CircularProgressIndicator(
                    strokeWidth: 2,
                    color: ConsoleColors.onAccent,
                  ),
                )
              : const Text('Record approval'),
        ),
      ],
    );
  }
}
