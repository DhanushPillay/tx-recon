/* AUTOMATICALLY GENERATED CODE DO NOT MODIFY */
/*   To generate run: "serverpod generate"    */

// ignore_for_file: implementation_imports
// ignore_for_file: library_private_types_in_public_api
// ignore_for_file: non_constant_identifier_names
// ignore_for_file: public_member_api_docs
// ignore_for_file: type_literal_in_constant_pattern
// ignore_for_file: use_super_parameters
// ignore_for_file: invalid_use_of_internal_member
// ignore_for_file: dead_code, unnecessary_type_check

// ignore_for_file: no_leading_underscores_for_library_prefixes
import 'package:serverpod_client/serverpod_client.dart' as _isc;
import 'package:tx_recon_console_client/src/protocol/recon/approval_log.dart'
    as _iv7am07a;
import 'package:tx_recon_console_client/src/protocol/recon/recon_transaction.dart'
    as _i1i9q8l3;
import 'package:tx_recon_console_client/src/protocol/recon/status_count.dart'
    as _i7jvmk5x;
import 'agent/priority_case.dart' as _iijr2287;
import 'agent/priority_queue.dart' as _idu978tm;
import 'recon/approval_log.dart' as _iokb52c7;
import 'recon/dashboard_summary.dart' as _ibzxwnf6;
import 'recon/recon_status.dart' as _i6km2cbp;
import 'recon/recon_transaction.dart' as _isfnx2wj;
import 'recon/status_count.dart' as _isanmivj;
export 'agent/priority_case.dart';
export 'agent/priority_queue.dart';
export 'recon/approval_log.dart';
export 'recon/dashboard_summary.dart';
export 'recon/recon_status.dart';
export 'recon/recon_transaction.dart';
export 'recon/status_count.dart';
export 'client.dart';

class Protocol extends _isc.SerializationManager
    implements _isc.ProtocolDeserializationProvider {
  Protocol._();

  factory Protocol() => _instance;

  static final Protocol _instance = Protocol._();

  @override
  _isc.ProtocolDeserialization get deserializationMetadata =>
      _isc.ProtocolDeserialization.cached(
        this,
        types: const [
          _isc.getType<_iijr2287.PriorityCase>,
          _isc.getType<_idu978tm.PriorityQueue>,
          _isc.getType<_iokb52c7.ApprovalLog>,
          _isc.getType<_ibzxwnf6.DashboardSummary>,
          _isc.getType<_i6km2cbp.ReconStatus>,
          _isc.getType<_isfnx2wj.ReconTransaction>,
          _isc.getType<_isanmivj.StatusCount>,
          _isc.getType<_iijr2287.PriorityCase?>,
          _isc.getType<_idu978tm.PriorityQueue?>,
          _isc.getType<_iokb52c7.ApprovalLog?>,
          _isc.getType<_ibzxwnf6.DashboardSummary?>,
          _isc.getType<_i6km2cbp.ReconStatus?>,
          _isc.getType<_isfnx2wj.ReconTransaction?>,
          _isc.getType<_isanmivj.StatusCount?>,
          _isc.getType<List<String>>,
          _isc.getType<List<_iijr2287.PriorityCase>>,
          _isc.getType<List<_iv7am07a.ApprovalLog>>,
          _isc.getType<List<_i7jvmk5x.StatusCount>>,
          _isc.getType<List<_i1i9q8l3.ReconTransaction>>,
        ],
        modules: const [],
        classNames: const [
          'PriorityCase',
          'PriorityQueue',
          'ApprovalLog',
          'DashboardSummary',
          'ReconStatus',
          'ReconTransaction',
          'StatusCount',
        ],
      );

  static String? getClassNameFromObjectJson(dynamic data) =>
      _isc.ProtocolDeserialization.readClassName(data);

  @override
  T deserialize<T>(
    dynamic data, [
    Type? t,
  ]) {
    t ??= T;
    final rawDataClassName = _isc.ProtocolDeserialization.readClassName(data);
    final dataClassName = rawDataClassName;
    if (dataClassName != null && dataClassName != getClassNameForType(t)) {
      try {
        return deserializeByClassName({
          'className': dataClassName,
          'data': data,
        });
      } on _isc.DeserializationClassNameNotFoundException catch (_) {
        // If the className is not recognized (e.g., older client receiving
        // data with a new subtype), fall back to deserializing without the
        // className, using the expected type T.
      }
    }

    if (t == _iijr2287.PriorityCase) {
      return _iijr2287.PriorityCase.fromJson(data) as T;
    }
    if (t == _idu978tm.PriorityQueue) {
      return _idu978tm.PriorityQueue.fromJson(data) as T;
    }
    if (t == _iokb52c7.ApprovalLog) {
      return _iokb52c7.ApprovalLog.fromJson(data) as T;
    }
    if (t == _ibzxwnf6.DashboardSummary) {
      return _ibzxwnf6.DashboardSummary.fromJson(data) as T;
    }
    if (t == _i6km2cbp.ReconStatus) {
      return _i6km2cbp.ReconStatus.fromJson(data) as T;
    }
    if (t == _isfnx2wj.ReconTransaction) {
      return _isfnx2wj.ReconTransaction.fromJson(data) as T;
    }
    if (t == _isanmivj.StatusCount) {
      return _isanmivj.StatusCount.fromJson(data) as T;
    }
    if (t == _isc.getType<_iijr2287.PriorityCase?>()) {
      return (data != null ? _iijr2287.PriorityCase.fromJson(data) : null) as T;
    }
    if (t == _isc.getType<_idu978tm.PriorityQueue?>()) {
      return (data != null ? _idu978tm.PriorityQueue.fromJson(data) : null)
          as T;
    }
    if (t == _isc.getType<_iokb52c7.ApprovalLog?>()) {
      return (data != null ? _iokb52c7.ApprovalLog.fromJson(data) : null) as T;
    }
    if (t == _isc.getType<_ibzxwnf6.DashboardSummary?>()) {
      return (data != null ? _ibzxwnf6.DashboardSummary.fromJson(data) : null)
          as T;
    }
    if (t == _isc.getType<_i6km2cbp.ReconStatus?>()) {
      return (data != null ? _i6km2cbp.ReconStatus.fromJson(data) : null) as T;
    }
    if (t == _isc.getType<_isfnx2wj.ReconTransaction?>()) {
      return (data != null ? _isfnx2wj.ReconTransaction.fromJson(data) : null)
          as T;
    }
    if (t == _isc.getType<_isanmivj.StatusCount?>()) {
      return (data != null ? _isanmivj.StatusCount.fromJson(data) : null) as T;
    }
    if (t == List<String>) {
      return (data as List).map((e) => deserialize<String>(e)).toList() as T;
    }
    if (t == List<_iijr2287.PriorityCase>) {
      return (data as List)
              .map((e) => deserialize<_iijr2287.PriorityCase>(e))
              .toList()
          as T;
    }
    if (t == List<_iv7am07a.ApprovalLog>) {
      return (data as List)
              .map((e) => deserialize<_iv7am07a.ApprovalLog>(e))
              .toList()
          as T;
    }
    if (t == List<_i7jvmk5x.StatusCount>) {
      return (data as List)
              .map((e) => deserialize<_i7jvmk5x.StatusCount>(e))
              .toList()
          as T;
    }
    if (t == List<_i1i9q8l3.ReconTransaction>) {
      return (data as List)
              .map((e) => deserialize<_i1i9q8l3.ReconTransaction>(e))
              .toList()
          as T;
    }
    return super.deserialize<T>(data, t);
  }

  static String? getClassNameForType(Type type) {
    return switch (type) {
      _iijr2287.PriorityCase => 'PriorityCase',
      _idu978tm.PriorityQueue => 'PriorityQueue',
      _iokb52c7.ApprovalLog => 'ApprovalLog',
      _ibzxwnf6.DashboardSummary => 'DashboardSummary',
      _i6km2cbp.ReconStatus => 'ReconStatus',
      _isfnx2wj.ReconTransaction => 'ReconTransaction',
      _isanmivj.StatusCount => 'StatusCount',
      _ => null,
    };
  }

  @override
  String? getClassNameForObject(Object? data) {
    String? className = super.getClassNameForObject(data);
    if (className != null) return className;

    if (data is Map<String, dynamic> && data['__className__'] is String) {
      return (data['__className__'] as String).replaceFirst(
        'tx_recon_console.',
        '',
      );
    }

    switch (data) {
      case _iijr2287.PriorityCase():
        return 'PriorityCase';
      case _idu978tm.PriorityQueue():
        return 'PriorityQueue';
      case _iokb52c7.ApprovalLog():
        return 'ApprovalLog';
      case _ibzxwnf6.DashboardSummary():
        return 'DashboardSummary';
      case _i6km2cbp.ReconStatus():
        return 'ReconStatus';
      case _isfnx2wj.ReconTransaction():
        return 'ReconTransaction';
      case _isanmivj.StatusCount():
        return 'StatusCount';
    }
    return null;
  }

  @override
  dynamic deserializeByClassName(Map<String, dynamic> data) {
    var dataClassName = data['className'];
    if (dataClassName is! String) {
      return super.deserializeByClassName(data);
    }
    if (dataClassName == 'PriorityCase') {
      return deserialize<_iijr2287.PriorityCase>(data['data']);
    }
    if (dataClassName == 'PriorityQueue') {
      return deserialize<_idu978tm.PriorityQueue>(data['data']);
    }
    if (dataClassName == 'ApprovalLog') {
      return deserialize<_iokb52c7.ApprovalLog>(data['data']);
    }
    if (dataClassName == 'DashboardSummary') {
      return deserialize<_ibzxwnf6.DashboardSummary>(data['data']);
    }
    if (dataClassName == 'ReconStatus') {
      return deserialize<_i6km2cbp.ReconStatus>(data['data']);
    }
    if (dataClassName == 'ReconTransaction') {
      return deserialize<_isfnx2wj.ReconTransaction>(data['data']);
    }
    if (dataClassName == 'StatusCount') {
      return deserialize<_isanmivj.StatusCount>(data['data']);
    }
    return super.deserializeByClassName(data);
  }

  @override
  String getModuleName() => 'tx_recon_console';

  /// Maps any `Record`s known to this [Protocol] to their JSON representation
  ///
  /// Throws in case the record type is not known.
  ///
  /// This method will return `null` (only) for `null` inputs.
  Map<String, dynamic>? mapRecordToJson(Record? record) {
    if (record == null) {
      return null;
    }
    throw Exception('Unsupported record type ${record.runtimeType}');
  }
}
