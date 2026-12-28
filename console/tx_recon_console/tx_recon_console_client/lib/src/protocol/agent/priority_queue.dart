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
import 'package:tx_recon_console_client/src/protocol/protocol.dart'
    as _ijsvprel;
import '../agent/priority_case.dart' as _ize42fqa;

/// Deterministic ordering of non-MATCHED console transactions.
abstract class PriorityQueue
    implements _isc.SerializableModel, _isc.ProtocolSerialization {
  PriorityQueue._({
    required this.snapshotId,
    this.batchDate,
    required this.filter,
    required this.count,
    required this.policy,
    required this.cases,
  });

  factory PriorityQueue({
    required String snapshotId,
    String? batchDate,
    required String filter,
    required int count,
    required String policy,
    required List<_ize42fqa.PriorityCase> cases,
  }) = _PriorityQueueImpl;

  factory PriorityQueue.fromJson(Map<String, dynamic> jsonSerialization) {
    return PriorityQueue(
      snapshotId: jsonSerialization['snapshotId'] as String,
      batchDate: jsonSerialization['batchDate'] as String?,
      filter: jsonSerialization['filter'] as String,
      count: jsonSerialization['count'] as int,
      policy: jsonSerialization['policy'] as String,
      cases: _ijsvprel.Protocol().deserialize<List<_ize42fqa.PriorityCase>>(
        jsonSerialization['cases'],
      ),
    );
  }

  String snapshotId;

  String? batchDate;

  /// Only OPEN is supported; excludes MATCHED, keeps pending rows.
  String filter;

  int count;

  /// Policy id; the console variant uses row fields only.
  String policy;

  List<_ize42fqa.PriorityCase> cases;

  /// Returns a shallow copy of this [PriorityQueue]
  /// with some or all fields replaced by the given arguments.
  @_isc.useResult
  PriorityQueue copyWith({
    String? snapshotId,
    String? batchDate,
    String? filter,
    int? count,
    String? policy,
    List<_ize42fqa.PriorityCase>? cases,
  });
  @override
  Map<String, dynamic> toJson() {
    return {
      '__className__': 'PriorityQueue',
      'snapshotId': snapshotId,
      if (batchDate != null) 'batchDate': batchDate,
      'filter': filter,
      'count': count,
      'policy': policy,
      'cases': cases.toJson(valueToJson: (v) => v.toJson()),
    };
  }

  @override
  Map<String, dynamic> toJsonForProtocol() {
    return {
      '__className__': 'PriorityQueue',
      'snapshotId': snapshotId,
      if (batchDate != null) 'batchDate': batchDate,
      'filter': filter,
      'count': count,
      'policy': policy,
      'cases': cases.toJson(valueToJson: (v) => v.toJsonForProtocol()),
    };
  }

  @override
  String toString() {
    return _isc.SerializationManager.encode(this);
  }
}

class _Undefined {}

class _PriorityQueueImpl extends PriorityQueue {
  _PriorityQueueImpl({
    required String snapshotId,
    String? batchDate,
    required String filter,
    required int count,
    required String policy,
    required List<_ize42fqa.PriorityCase> cases,
  }) : super._(
         snapshotId: snapshotId,
         batchDate: batchDate,
         filter: filter,
         count: count,
         policy: policy,
         cases: cases,
       );

  /// Returns a shallow copy of this [PriorityQueue]
  /// with some or all fields replaced by the given arguments.
  @_isc.useResult
  @override
  PriorityQueue copyWith({
    String? snapshotId,
    Object? batchDate = _Undefined,
    String? filter,
    int? count,
    String? policy,
    List<_ize42fqa.PriorityCase>? cases,
  }) {
    return PriorityQueue(
      snapshotId: snapshotId ?? this.snapshotId,
      batchDate: batchDate is String? ? batchDate : this.batchDate,
      filter: filter ?? this.filter,
      count: count ?? this.count,
      policy: policy ?? this.policy,
      cases: cases ?? this.cases.map((e0) => e0.copyWith()).toList(),
    );
  }
}
