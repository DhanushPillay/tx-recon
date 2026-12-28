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
import 'package:serverpod/protocol.dart' as _isp;
import 'package:serverpod/serverpod.dart' as _is;
import 'package:tx_recon_console_server/src/generated/recon/approval_log.dart'
    as _ialqk37i;
import 'package:tx_recon_console_server/src/generated/recon/recon_transaction.dart'
    as _iiwrq4na;
import 'package:tx_recon_console_server/src/generated/recon/status_count.dart'
    as _ix8vq4a3;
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

class Protocol extends _is.DatabaseSerializationManager
    implements _is.DatabaseProtocolDeserializationProvider {
  Protocol._();

  factory Protocol() => _instance;

  static final Protocol _instance = Protocol._();

  @override
  _is.ProtocolDeserialization get deserializationMetadata =>
      _is.ProtocolDeserialization.cached(
        this,
        types: const [
          _is.getType<_iijr2287.PriorityCase>,
          _is.getType<_idu978tm.PriorityQueue>,
          _is.getType<_iokb52c7.ApprovalLog>,
          _is.getType<_ibzxwnf6.DashboardSummary>,
          _is.getType<_i6km2cbp.ReconStatus>,
          _is.getType<_isfnx2wj.ReconTransaction>,
          _is.getType<_isanmivj.StatusCount>,
          _is.getType<_iijr2287.PriorityCase?>,
          _is.getType<_idu978tm.PriorityQueue?>,
          _is.getType<_iokb52c7.ApprovalLog?>,
          _is.getType<_ibzxwnf6.DashboardSummary?>,
          _is.getType<_i6km2cbp.ReconStatus?>,
          _is.getType<_isfnx2wj.ReconTransaction?>,
          _is.getType<_isanmivj.StatusCount?>,
          _is.getType<List<String>>,
          _is.getType<List<_iijr2287.PriorityCase>>,
          _is.getType<List<_ialqk37i.ApprovalLog>>,
          _is.getType<List<_ix8vq4a3.StatusCount>>,
          _is.getType<List<_iiwrq4na.ReconTransaction>>,
        ],
        modules: const [_isp.Protocol.new],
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

  static List<_isp.TableDefinition> get targetTableDefinitions => [
    ..._ownTableDefinitions,
    ..._isp.Protocol.targetTableDefinitions,
  ];

  static List<_isp.TableDefinition> get _ownTableDefinitions => [
    _isp.TableDefinition(
      name: 'approval_log',
      dartName: 'ApprovalLog',
      schema: 'public',
      module: 'tx_recon_console',
      columns: [
        _isp.ColumnDefinition(
          name: 'id',
          columnType: _isp.ColumnType.bigint,
          isNullable: false,
          dartType: 'int?',
          columnDefault: 'serial',
        ),
        _isp.ColumnDefinition(
          name: 'txnId',
          columnType: _isp.ColumnType.text,
          isNullable: false,
          dartType: 'String',
        ),
        _isp.ColumnDefinition(
          name: 'reason',
          columnType: _isp.ColumnType.text,
          isNullable: false,
          dartType: 'String',
        ),
        _isp.ColumnDefinition(
          name: 'approvedAt',
          columnType: _isp.ColumnType.timestampWithoutTimeZone,
          isNullable: false,
          dartType: 'DateTime',
        ),
      ],
      foreignKeys: [],
      indexes: [],
      managed: true,
    ),
    _isp.TableDefinition(
      name: 'recon_transaction',
      dartName: 'ReconTransaction',
      schema: 'public',
      module: 'tx_recon_console',
      columns: [
        _isp.ColumnDefinition(
          name: 'id',
          columnType: _isp.ColumnType.bigint,
          isNullable: false,
          dartType: 'int?',
          columnDefault: 'serial',
        ),
        _isp.ColumnDefinition(
          name: 'txnId',
          columnType: _isp.ColumnType.text,
          isNullable: false,
          dartType: 'String',
        ),
        _isp.ColumnDefinition(
          name: 'amountPaise',
          columnType: _isp.ColumnType.bigint,
          isNullable: false,
          dartType: 'int',
        ),
        _isp.ColumnDefinition(
          name: 'feePaise',
          columnType: _isp.ColumnType.bigint,
          isNullable: false,
          dartType: 'int',
        ),
        _isp.ColumnDefinition(
          name: 'gstPaise',
          columnType: _isp.ColumnType.bigint,
          isNullable: false,
          dartType: 'int',
        ),
        _isp.ColumnDefinition(
          name: 'netPaise',
          columnType: _isp.ColumnType.bigint,
          isNullable: false,
          dartType: 'int',
        ),
        _isp.ColumnDefinition(
          name: 'settledPaise',
          columnType: _isp.ColumnType.bigint,
          isNullable: true,
          dartType: 'int?',
        ),
        _isp.ColumnDefinition(
          name: 'currency',
          columnType: _isp.ColumnType.text,
          isNullable: false,
          dartType: 'String',
        ),
        _isp.ColumnDefinition(
          name: 'status',
          columnType: _isp.ColumnType.text,
          isNullable: false,
          dartType: 'protocol:ReconStatus',
        ),
        _isp.ColumnDefinition(
          name: 'merchantId',
          columnType: _isp.ColumnType.text,
          isNullable: false,
          dartType: 'String',
        ),
        _isp.ColumnDefinition(
          name: 'instrumentType',
          columnType: _isp.ColumnType.text,
          isNullable: false,
          dartType: 'String',
        ),
        _isp.ColumnDefinition(
          name: 'bankRefId',
          columnType: _isp.ColumnType.text,
          isNullable: true,
          dartType: 'String?',
        ),
        _isp.ColumnDefinition(
          name: 'transactedAt',
          columnType: _isp.ColumnType.timestampWithoutTimeZone,
          isNullable: true,
          dartType: 'DateTime?',
        ),
        _isp.ColumnDefinition(
          name: 'isDemo',
          columnType: _isp.ColumnType.boolean,
          isNullable: false,
          dartType: 'bool',
        ),
      ],
      foreignKeys: [],
      indexes: [
        _isp.IndexDefinition(
          indexName: 'recon_transaction_txn_id_idx',
          tableSpace: null,
          elements: [
            _isp.IndexElementDefinition(
              type: _isp.IndexElementDefinitionType.column,
              definition: 'txnId',
            ),
          ],
          type: 'btree',
          isUnique: true,
          isPrimary: false,
        ),
        _isp.IndexDefinition(
          indexName: 'recon_transaction_status_idx',
          tableSpace: null,
          elements: [
            _isp.IndexElementDefinition(
              type: _isp.IndexElementDefinitionType.column,
              definition: 'status',
            ),
          ],
          type: 'btree',
          isUnique: false,
          isPrimary: false,
        ),
      ],
      managed: true,
    ),
  ];

  static String? getClassNameFromObjectJson(dynamic data) =>
      _is.ProtocolDeserialization.readClassName(data);

  @override
  T deserialize<T>(
    dynamic data, [
    Type? t,
  ]) {
    t ??= T;
    final rawDataClassName = _is.ProtocolDeserialization.readClassName(data);
    final dataClassName = rawDataClassName;
    if (dataClassName != null && dataClassName != getClassNameForType(t)) {
      try {
        return deserializeByClassName({
          'className': dataClassName,
          'data': data,
        });
      } on _is.DeserializationClassNameNotFoundException catch (_) {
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
    if (t == _is.getType<_iijr2287.PriorityCase?>()) {
      return (data != null ? _iijr2287.PriorityCase.fromJson(data) : null) as T;
    }
    if (t == _is.getType<_idu978tm.PriorityQueue?>()) {
      return (data != null ? _idu978tm.PriorityQueue.fromJson(data) : null)
          as T;
    }
    if (t == _is.getType<_iokb52c7.ApprovalLog?>()) {
      return (data != null ? _iokb52c7.ApprovalLog.fromJson(data) : null) as T;
    }
    if (t == _is.getType<_ibzxwnf6.DashboardSummary?>()) {
      return (data != null ? _ibzxwnf6.DashboardSummary.fromJson(data) : null)
          as T;
    }
    if (t == _is.getType<_i6km2cbp.ReconStatus?>()) {
      return (data != null ? _i6km2cbp.ReconStatus.fromJson(data) : null) as T;
    }
    if (t == _is.getType<_isfnx2wj.ReconTransaction?>()) {
      return (data != null ? _isfnx2wj.ReconTransaction.fromJson(data) : null)
          as T;
    }
    if (t == _is.getType<_isanmivj.StatusCount?>()) {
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
    if (t == List<_ialqk37i.ApprovalLog>) {
      return (data as List)
              .map((e) => deserialize<_ialqk37i.ApprovalLog>(e))
              .toList()
          as T;
    }
    if (t == List<_ix8vq4a3.StatusCount>) {
      return (data as List)
              .map((e) => deserialize<_ix8vq4a3.StatusCount>(e))
              .toList()
          as T;
    }
    if (t == List<_iiwrq4na.ReconTransaction>) {
      return (data as List)
              .map((e) => deserialize<_iiwrq4na.ReconTransaction>(e))
              .toList()
          as T;
    }
    final modules = deserializationMetadata.modulesForDeserialization(
      t,
      className: rawDataClassName,
    );
    for (final module in modules) {
      try {
        return module.deserialize<T>(data, t);
      } on _is.DeserializationTypeNotFoundException catch (_) {}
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
    className = _isp.Protocol().getClassNameForObject(data);
    if (className != null) {
      return className.contains('.') ? className : 'serverpod.$className';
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
    if (dataClassName.startsWith('serverpod.')) {
      return _isp.Protocol().deserializeByClassName({
        ...data,
        'className': dataClassName.substring(10),
      });
    }
    return super.deserializeByClassName(data);
  }

  @override
  _is.Table? getTableForType(Type t) {
    {
      var table = _isp.Protocol().getTableForType(t);
      if (table != null) {
        return table;
      }
    }
    switch (t) {
      case _iokb52c7.ApprovalLog:
        return _iokb52c7.ApprovalLog.t;
      case _isfnx2wj.ReconTransaction:
        return _isfnx2wj.ReconTransaction.t;
    }
    return null;
  }

  @override
  List<_isp.TableDefinition> getTargetTableDefinitions() =>
      targetTableDefinitions;

  @override
  List<_isp.TableDefinition> getOwnTableDefinitions() => _ownTableDefinitions;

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
    try {
      return _isp.Protocol().mapRecordToJson(record);
    } catch (_) {}
    throw Exception('Unsupported record type ${record.runtimeType}');
  }
}
