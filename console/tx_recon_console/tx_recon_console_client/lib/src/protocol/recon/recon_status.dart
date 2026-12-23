/* AUTOMATICALLY GENERATED CODE DO NOT MODIFY */
/*   To generate run: "serverpod generate"    */

// ignore_for_file: implementation_imports
// ignore_for_file: library_private_types_in_public_api
// ignore_for_file: non_constant_identifier_names
// ignore_for_file: public_member_api_docs
// ignore_for_file: type_literal_in_constant_pattern
// ignore_for_file: use_super_parameters
// ignore_for_file: invalid_use_of_internal_member

// ignore_for_file: no_leading_underscores_for_library_prefixes
import 'package:serverpod_client/serverpod_client.dart' as _isc;

/// Reconciliation outcome for a transaction. Names mirror
/// docs/DATA_DICTIONARY.md in the tx-recon pipeline.
enum ReconStatus implements _isc.SerializableModel {
  MATCHED,
  EXCEPTION_FEE_MISMATCH,
  EXCEPTION_MISSING_WEBHOOK,
  EXCEPTION_MISSING_BANK_STATEMENT,
  EXCEPTION_DUPLICATE_SETTLEMENT,
  EXCEPTION_DUPLICATE_WEBHOOK,
  EXCEPTION_INVALID,
  EXCEPTION_CURRENCY_MISMATCH,
  EXCEPTION_LATE_UNRESOLVED,
  EXCEPTION_REVERSAL,
  PENDING_RECONCILIATION;

  static ReconStatus fromJson(String name) {
    switch (name) {
      case 'MATCHED':
        return ReconStatus.MATCHED;
      case 'EXCEPTION_FEE_MISMATCH':
        return ReconStatus.EXCEPTION_FEE_MISMATCH;
      case 'EXCEPTION_MISSING_WEBHOOK':
        return ReconStatus.EXCEPTION_MISSING_WEBHOOK;
      case 'EXCEPTION_MISSING_BANK_STATEMENT':
        return ReconStatus.EXCEPTION_MISSING_BANK_STATEMENT;
      case 'EXCEPTION_DUPLICATE_SETTLEMENT':
        return ReconStatus.EXCEPTION_DUPLICATE_SETTLEMENT;
      case 'EXCEPTION_DUPLICATE_WEBHOOK':
        return ReconStatus.EXCEPTION_DUPLICATE_WEBHOOK;
      case 'EXCEPTION_INVALID':
        return ReconStatus.EXCEPTION_INVALID;
      case 'EXCEPTION_CURRENCY_MISMATCH':
        return ReconStatus.EXCEPTION_CURRENCY_MISMATCH;
      case 'EXCEPTION_LATE_UNRESOLVED':
        return ReconStatus.EXCEPTION_LATE_UNRESOLVED;
      case 'EXCEPTION_REVERSAL':
        return ReconStatus.EXCEPTION_REVERSAL;
      case 'PENDING_RECONCILIATION':
        return ReconStatus.PENDING_RECONCILIATION;
      default:
        throw ArgumentError(
          'Value "$name" cannot be converted to "ReconStatus"',
        );
    }
  }

  @override
  String toJson() => name;

  @override
  String toString() => name;
}
