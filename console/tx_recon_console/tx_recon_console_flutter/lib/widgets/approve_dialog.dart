// ignore: deprecated_member_use
import 'package:flutter/material.dart';

/// Maker-checker approval form: a reason is required before submitting.
/// Approval writes an audit log row only; it never changes match status.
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

  @override
  void dispose() {
    _controller.dispose();
    super.dispose();
  }

  Future<void> _submit() async {
    setState(() => _busy = true);
    try {
      await widget.onApprove(_controller.text.trim());
      if (mounted) Navigator.of(context).pop(true);
    } catch (e) {
      if (mounted) {
        ScaffoldMessenger.of(
          context,
        ).showSnackBar(SnackBar(content: Text('Approval failed: $e')));
      }
    } finally {
      if (mounted) setState(() => _busy = false);
    }
  }

  @override
  Widget build(BuildContext context) {
    final reason = _controller.text.trim();
    return AlertDialog(
      title: Text('Approve ${widget.txnId}'),
      content: TextField(
        controller: _controller,
        autofocus: true,
        decoration: const InputDecoration(
          labelText: 'Reason (required)',
          hintText: 'e.g. checked against bank statement',
        ),
        onChanged: (_) => setState(() {}),
      ),
      actions: [
        TextButton(
          onPressed: _busy ? null : () => Navigator.of(context).pop(false),
          child: const Text('Cancel'),
        ),
        FilledButton(
          onPressed: (reason.isEmpty || _busy) ? null : _submit,
          child: const Text('Record approval'),
        ),
      ],
    );
  }
}
