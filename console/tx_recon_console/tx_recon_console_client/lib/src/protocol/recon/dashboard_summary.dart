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

/// Aggregate view of the reconciliation queue.
abstract class DashboardSummary
    implements _isc.SerializableModel, _isc.ProtocolSerialization {
  DashboardSummary._({
    required this.matched,
    required this.exceptions,
    required this.matchRate,
    required this.residualPaise,
  });

  factory DashboardSummary({
    required int matched,
    required int exceptions,
    required double matchRate,
    required int residualPaise,
  }) = _DashboardSummaryImpl;

  factory DashboardSummary.fromJson(Map<String, dynamic> jsonSerialization) {
    return DashboardSummary(
      matched: jsonSerialization['matched'] as int,
      exceptions: jsonSerialization['exceptions'] as int,
      matchRate: (jsonSerialization['matchRate'] as num).toDouble(),
      residualPaise: jsonSerialization['residualPaise'] as int,
    );
  }

  int matched;

  int exceptions;

  /// MATCHED / (MATCHED + all exceptions), 0.0 when empty.
  double matchRate;

  /// Sum of |amount - settled| across exception rows, in paise.
  int residualPaise;

  /// Returns a shallow copy of this [DashboardSummary]
  /// with some or all fields replaced by the given arguments.
  @_isc.useResult
  DashboardSummary copyWith({
    int? matched,
    int? exceptions,
    double? matchRate,
    int? residualPaise,
  });
  @override
  Map<String, dynamic> toJson() {
    return {
      '__className__': 'DashboardSummary',
      'matched': matched,
      'exceptions': exceptions,
      'matchRate': matchRate,
      'residualPaise': residualPaise,
    };
  }

  @override
  Map<String, dynamic> toJsonForProtocol() {
    return {
      '__className__': 'DashboardSummary',
      'matched': matched,
      'exceptions': exceptions,
      'matchRate': matchRate,
      'residualPaise': residualPaise,
    };
  }

  @override
  String toString() {
    return _isc.SerializationManager.encode(this);
  }
}

class _DashboardSummaryImpl extends DashboardSummary {
  _DashboardSummaryImpl({
    required int matched,
    required int exceptions,
    required double matchRate,
    required int residualPaise,
  }) : super._(
         matched: matched,
         exceptions: exceptions,
         matchRate: matchRate,
         residualPaise: residualPaise,
       );

  /// Returns a shallow copy of this [DashboardSummary]
  /// with some or all fields replaced by the given arguments.
  @_isc.useResult
  @override
  DashboardSummary copyWith({
    int? matched,
    int? exceptions,
    double? matchRate,
    int? residualPaise,
  }) {
    return DashboardSummary(
      matched: matched ?? this.matched,
      exceptions: exceptions ?? this.exceptions,
      matchRate: matchRate ?? this.matchRate,
      residualPaise: residualPaise ?? this.residualPaise,
    );
  }
}
