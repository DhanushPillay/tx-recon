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
import 'dart:async' as _ida;
import 'package:serverpod/serverpod.dart' as _is;
import '../recon/recon_status.dart' as _i3ypmbm2;

/// One reconciled transaction, mirroring the pipeline's
/// nessie.db.fact_reconciliation mart plus the fee breakdown.
abstract class ReconTransaction
    implements _is.TableRow<int?>, _is.ProtocolSerialization {
  ReconTransaction._({
    this.id,
    required this.txnId,
    required this.amountPaise,
    required this.feePaise,
    required this.gstPaise,
    required this.netPaise,
    this.settledPaise,
    required this.currency,
    required this.status,
    required this.merchantId,
    required this.instrumentType,
    this.bankRefId,
    this.transactedAt,
    required this.isDemo,
  });

  factory ReconTransaction({
    int? id,
    required String txnId,
    required int amountPaise,
    required int feePaise,
    required int gstPaise,
    required int netPaise,
    int? settledPaise,
    required String currency,
    required _i3ypmbm2.ReconStatus status,
    required String merchantId,
    required String instrumentType,
    String? bankRefId,
    DateTime? transactedAt,
    required bool isDemo,
  }) = _ReconTransactionImpl;

  factory ReconTransaction.fromJson(Map<String, dynamic> jsonSerialization) {
    return ReconTransaction(
      id: jsonSerialization['id'] as int?,
      txnId: jsonSerialization['txnId'] as String,
      amountPaise: jsonSerialization['amountPaise'] as int,
      feePaise: jsonSerialization['feePaise'] as int,
      gstPaise: jsonSerialization['gstPaise'] as int,
      netPaise: jsonSerialization['netPaise'] as int,
      settledPaise: jsonSerialization['settledPaise'] as int?,
      currency: jsonSerialization['currency'] as String,
      status: _i3ypmbm2.ReconStatus.fromJson(
        (jsonSerialization['status'] as String),
      ),
      merchantId: jsonSerialization['merchantId'] as String,
      instrumentType: jsonSerialization['instrumentType'] as String,
      bankRefId: jsonSerialization['bankRefId'] as String?,
      transactedAt: jsonSerialization['transactedAt'] == null
          ? null
          : _is.DateTimeJsonExtension.fromJson(
              jsonSerialization['transactedAt'],
            ),
      isDemo: _is.BoolJsonExtension.fromJson(jsonSerialization['isDemo']),
    );
  }

  static final t = ReconTransactionTable();

  static const db = ReconTransactionRepository._();

  @override
  int? id;

  /// Gateway transaction id (unique per row).
  String txnId;

  /// Gross amount charged to the customer, in paise.
  int amountPaise;

  /// Expected total fee (MDR + GST), in paise.
  int feePaise;

  /// Expected GST on the fee, in paise.
  int gstPaise;

  /// Expected net settlement (amount - fee - gst), in paise.
  int netPaise;

  /// Amount seen in the settlement file, in paise. Null when absent.
  int? settledPaise;

  String currency;

  _i3ypmbm2.ReconStatus status;

  String merchantId;

  String instrumentType;

  String? bankRefId;

  DateTime? transactedAt;

  /// True for rows produced by the console's demo matcher.
  bool isDemo;

  @override
  _is.Table<int?> get table => t;

  /// Returns a shallow copy of this [ReconTransaction]
  /// with some or all fields replaced by the given arguments.
  @_is.useResult
  ReconTransaction copyWith({
    int? id,
    String? txnId,
    int? amountPaise,
    int? feePaise,
    int? gstPaise,
    int? netPaise,
    int? settledPaise,
    String? currency,
    _i3ypmbm2.ReconStatus? status,
    String? merchantId,
    String? instrumentType,
    String? bankRefId,
    DateTime? transactedAt = const _is.$UndefinedDateTime(),
    bool? isDemo,
  });
  @override
  Map<String, dynamic> toJson() {
    return {
      '__className__': 'ReconTransaction',
      if (id != null) 'id': id,
      'txnId': txnId,
      'amountPaise': amountPaise,
      'feePaise': feePaise,
      'gstPaise': gstPaise,
      'netPaise': netPaise,
      if (settledPaise != null) 'settledPaise': settledPaise,
      'currency': currency,
      'status': status.toJson(),
      'merchantId': merchantId,
      'instrumentType': instrumentType,
      if (bankRefId != null) 'bankRefId': bankRefId,
      if (transactedAt != null) 'transactedAt': transactedAt?.toJson(),
      'isDemo': isDemo,
    };
  }

  @override
  Map<String, dynamic> toJsonForProtocol() {
    return {
      '__className__': 'ReconTransaction',
      if (id != null) 'id': id,
      'txnId': txnId,
      'amountPaise': amountPaise,
      'feePaise': feePaise,
      'gstPaise': gstPaise,
      'netPaise': netPaise,
      if (settledPaise != null) 'settledPaise': settledPaise,
      'currency': currency,
      'status': status.toJson(),
      'merchantId': merchantId,
      'instrumentType': instrumentType,
      if (bankRefId != null) 'bankRefId': bankRefId,
      if (transactedAt != null) 'transactedAt': transactedAt?.toJson(),
      'isDemo': isDemo,
    };
  }

  static ReconTransactionInclude include() {
    return ReconTransactionInclude._();
  }

  static ReconTransactionIncludeList includeList({
    _is.WhereExpressionBuilder<ReconTransactionTable>? where,
    int? limit,
    int? offset,
    _is.OrderByBuilder<ReconTransactionTable>? orderBy,
    _is.OrderByListBuilder<ReconTransactionTable>? orderByList,
    ReconTransactionInclude? include,
  }) {
    return ReconTransactionIncludeList._(
      where: where,
      limit: limit,
      offset: offset,
      orderBy: orderBy?.call(ReconTransaction.t),
      orderByList: orderByList?.call(ReconTransaction.t),
      include: include,
    );
  }

  @override
  String toString() {
    return _is.SerializationManager.encode(this);
  }
}

class _Undefined {}

class _ReconTransactionImpl extends ReconTransaction {
  _ReconTransactionImpl({
    int? id,
    required String txnId,
    required int amountPaise,
    required int feePaise,
    required int gstPaise,
    required int netPaise,
    int? settledPaise,
    required String currency,
    required _i3ypmbm2.ReconStatus status,
    required String merchantId,
    required String instrumentType,
    String? bankRefId,
    DateTime? transactedAt,
    required bool isDemo,
  }) : super._(
         id: id,
         txnId: txnId,
         amountPaise: amountPaise,
         feePaise: feePaise,
         gstPaise: gstPaise,
         netPaise: netPaise,
         settledPaise: settledPaise,
         currency: currency,
         status: status,
         merchantId: merchantId,
         instrumentType: instrumentType,
         bankRefId: bankRefId,
         transactedAt: transactedAt,
         isDemo: isDemo,
       );

  /// Returns a shallow copy of this [ReconTransaction]
  /// with some or all fields replaced by the given arguments.
  @_is.useResult
  @override
  ReconTransaction copyWith({
    Object? id = _Undefined,
    String? txnId,
    int? amountPaise,
    int? feePaise,
    int? gstPaise,
    int? netPaise,
    Object? settledPaise = _Undefined,
    String? currency,
    _i3ypmbm2.ReconStatus? status,
    String? merchantId,
    String? instrumentType,
    Object? bankRefId = _Undefined,
    DateTime? transactedAt = const _is.$UndefinedDateTime(),
    bool? isDemo,
  }) {
    return ReconTransaction(
      id: id is int? ? id : this.id,
      txnId: txnId ?? this.txnId,
      amountPaise: amountPaise ?? this.amountPaise,
      feePaise: feePaise ?? this.feePaise,
      gstPaise: gstPaise ?? this.gstPaise,
      netPaise: netPaise ?? this.netPaise,
      settledPaise: settledPaise is int? ? settledPaise : this.settledPaise,
      currency: currency ?? this.currency,
      status: status ?? this.status,
      merchantId: merchantId ?? this.merchantId,
      instrumentType: instrumentType ?? this.instrumentType,
      bankRefId: bankRefId is String? ? bankRefId : this.bankRefId,
      transactedAt: transactedAt is _is.UndefinedSentinel
          ? this.transactedAt
          : transactedAt,
      isDemo: isDemo ?? this.isDemo,
    );
  }
}

class ReconTransactionUpdateTable
    extends _is.UpdateTable<ReconTransactionTable> {
  ReconTransactionUpdateTable(super.table);

  _is.ColumnValue<String, String> txnId(String value) => _is.ColumnValue(
    table.txnId,
    value,
  );

  _is.ColumnValue<int, int> amountPaise(int value) => _is.ColumnValue(
    table.amountPaise,
    value,
  );

  _is.ColumnValue<int, int> feePaise(int value) => _is.ColumnValue(
    table.feePaise,
    value,
  );

  _is.ColumnValue<int, int> gstPaise(int value) => _is.ColumnValue(
    table.gstPaise,
    value,
  );

  _is.ColumnValue<int, int> netPaise(int value) => _is.ColumnValue(
    table.netPaise,
    value,
  );

  _is.ColumnValue<int, int> settledPaise(int? value) => _is.ColumnValue(
    table.settledPaise,
    value,
  );

  _is.ColumnValue<String, String> currency(String value) => _is.ColumnValue(
    table.currency,
    value,
  );

  _is.ColumnValue<_i3ypmbm2.ReconStatus, _i3ypmbm2.ReconStatus> status(
    _i3ypmbm2.ReconStatus value,
  ) => _is.ColumnValue(
    table.status,
    value,
  );

  _is.ColumnValue<String, String> merchantId(String value) => _is.ColumnValue(
    table.merchantId,
    value,
  );

  _is.ColumnValue<String, String> instrumentType(String value) =>
      _is.ColumnValue(
        table.instrumentType,
        value,
      );

  _is.ColumnValue<String, String> bankRefId(String? value) => _is.ColumnValue(
    table.bankRefId,
    value,
  );

  _is.ColumnValue<DateTime, DateTime> transactedAt(DateTime? value) =>
      _is.ColumnValue(
        table.transactedAt,
        value,
      );

  _is.ColumnValue<bool, bool> isDemo(bool value) => _is.ColumnValue(
    table.isDemo,
    value,
  );
}

class ReconTransactionTable extends _is.Table<int?> {
  ReconTransactionTable({super.tableRelation})
    : super(tableName: 'recon_transaction') {
    updateTable = ReconTransactionUpdateTable(this);
    txnId = _is.ColumnString(
      'txnId',
      this,
    );
    amountPaise = _is.ColumnInt(
      'amountPaise',
      this,
    );
    feePaise = _is.ColumnInt(
      'feePaise',
      this,
    );
    gstPaise = _is.ColumnInt(
      'gstPaise',
      this,
    );
    netPaise = _is.ColumnInt(
      'netPaise',
      this,
    );
    settledPaise = _is.ColumnInt(
      'settledPaise',
      this,
    );
    currency = _is.ColumnString(
      'currency',
      this,
    );
    status = _is.ColumnEnum(
      'status',
      this,
      _is.EnumSerialization.byName,
    );
    merchantId = _is.ColumnString(
      'merchantId',
      this,
    );
    instrumentType = _is.ColumnString(
      'instrumentType',
      this,
    );
    bankRefId = _is.ColumnString(
      'bankRefId',
      this,
    );
    transactedAt = _is.ColumnDateTime(
      'transactedAt',
      this,
    );
    isDemo = _is.ColumnBool(
      'isDemo',
      this,
    );
  }

  late final ReconTransactionUpdateTable updateTable;

  /// Gateway transaction id (unique per row).
  late final _is.ColumnString txnId;

  /// Gross amount charged to the customer, in paise.
  late final _is.ColumnInt amountPaise;

  /// Expected total fee (MDR + GST), in paise.
  late final _is.ColumnInt feePaise;

  /// Expected GST on the fee, in paise.
  late final _is.ColumnInt gstPaise;

  /// Expected net settlement (amount - fee - gst), in paise.
  late final _is.ColumnInt netPaise;

  /// Amount seen in the settlement file, in paise. Null when absent.
  late final _is.ColumnInt settledPaise;

  late final _is.ColumnString currency;

  late final _is.ColumnEnum<_i3ypmbm2.ReconStatus> status;

  late final _is.ColumnString merchantId;

  late final _is.ColumnString instrumentType;

  late final _is.ColumnString bankRefId;

  late final _is.ColumnDateTime transactedAt;

  /// True for rows produced by the console's demo matcher.
  late final _is.ColumnBool isDemo;

  @override
  List<_is.Column> get columns => [
    id,
    txnId,
    amountPaise,
    feePaise,
    gstPaise,
    netPaise,
    settledPaise,
    currency,
    status,
    merchantId,
    instrumentType,
    bankRefId,
    transactedAt,
    isDemo,
  ];
}

class ReconTransactionInclude extends _is.IncludeObject {
  ReconTransactionInclude._();

  @override
  Map<String, _is.Include?> get includes => {};

  @override
  _is.Table<int?> get table => ReconTransaction.t;
}

class ReconTransactionIncludeList extends _is.IncludeList {
  ReconTransactionIncludeList._({
    _is.WhereExpressionBuilder<ReconTransactionTable>? where,
    super.limit,
    super.offset,
    super.orderBy,
    super.orderByList,
    super.include,
  }) {
    super.where = where?.call(ReconTransaction.t);
  }

  @override
  Map<String, _is.Include?> get includes => include?.includes ?? {};

  @override
  _is.Table<int?> get table => ReconTransaction.t;
}

class ReconTransactionRepository {
  const ReconTransactionRepository._();

  /// Returns a list of [ReconTransaction]s matching the given query parameters.
  ///
  /// Use [where] to specify which items to include in the return value.
  /// If none is specified, all items will be returned.
  ///
  /// To specify the order of the items use [orderBy] or [orderByList]
  /// when sorting by multiple columns.
  ///
  /// The maximum number of items can be set by [limit]. If no limit is set,
  /// all items matching the query will be returned.
  ///
  /// [offset] defines how many items to skip, after which [limit] (or all)
  /// items are read from the database.
  ///
  /// ```dart
  /// var persons = await Persons.db.find(
  ///   session,
  ///   where: (t) => t.lastName.equals('Jones'),
  ///   orderBy: (t) => t.firstName,
  ///   limit: 100,
  /// );
  /// ```
  Future<List<ReconTransaction>> find(
    _is.DatabaseSession session, {
    _is.WhereExpressionBuilder<ReconTransactionTable>? where,
    int? limit,
    int? offset,
    _is.OrderByBuilder<ReconTransactionTable>? orderBy,
    _is.OrderByListBuilder<ReconTransactionTable>? orderByList,
    _is.Transaction? transaction,
    _is.LockMode? lockMode,
    _is.LockBehavior? lockBehavior,
  }) async {
    return session.db.find<ReconTransaction>(
      where: where?.call(ReconTransaction.t),
      orderBy: orderBy?.call(ReconTransaction.t),
      orderByList: orderByList?.call(ReconTransaction.t),
      limit: limit,
      offset: offset,
      transaction: transaction,
      lockMode: lockMode,
      lockBehavior: lockBehavior,
    );
  }

  /// Emits [ReconTransaction]s matching the given query parameters every time the
  /// source tables are modified.
  ///
  /// Use [where] to specify which items to include in the return value.
  /// If none is specified, all items will be returned.
  ///
  /// To specify the order of the items use [orderBy] or [orderByList]
  /// when sorting by multiple columns.
  ///
  /// The maximum number of items can be set by [limit]. If no limit is set,
  /// all items matching the query will be returned.
  ///
  /// [offset] defines how many items to skip, after which [limit] (or all)
  /// items are read from the database.
  ///
  /// Use [throttle] to specify the minimum interval between queries. It can
  /// also be set to `null`, in which case the stream will only be throttled
  /// when its subscription is paused.
  ///
  /// Source tables are collected from the queried table, [where], [orderBy],
  /// [orderByList], and the [include] graph. [alsoTriggerOnTables] is added
  /// to that set. Pass [Table] instances such as `ReconTransaction.t`.
  ///
  /// Raw [Expression] SQL is not inspected. Tables referenced only in raw
  /// SQL must be passed via [alsoTriggerOnTables].
  ///
  /// The stream always reads committed state and never joins an ambient
  /// [Transaction]. Emissions for a write fire after that write commits.
  ///
  /// Currently only supported on SQLite. Calling this method on PostgreSQL
  /// throws an [UnsupportedError].
  ///
  /// ```dart
  /// var subscription = Persons.db.watch(
  ///   session,
  ///   where: (t) => t.lastName.equals('Jones'),
  ///   orderBy: (t) => t.firstName,
  ///   limit: 100,
  /// ).listen((persons) {
  ///   // Handle the latest matching rows.
  /// });
  /// ```
  _ida.Stream<List<ReconTransaction>> watch(
    _is.DatabaseSession session, {
    _is.WhereExpressionBuilder<ReconTransactionTable>? where,
    int? limit,
    int? offset,
    _is.OrderByBuilder<ReconTransactionTable>? orderBy,
    _is.OrderByListBuilder<ReconTransactionTable>? orderByList,
    Duration? throttle = const Duration(milliseconds: 30),
    Iterable<_is.Table>? alsoTriggerOnTables,
  }) {
    return session.db.watch<ReconTransaction>(
      where: where?.call(ReconTransaction.t),
      orderBy: orderBy?.call(ReconTransaction.t),
      orderByList: orderByList?.call(ReconTransaction.t),
      limit: limit,
      offset: offset,
      throttle: throttle,
      alsoTriggerOnTables: alsoTriggerOnTables,
    );
  }

  /// Returns the first matching [ReconTransaction] matching the given query parameters.
  ///
  /// Use [where] to specify which items to include in the return value.
  /// If none is specified, all items will be returned.
  ///
  /// To specify the order use [orderBy] or [orderByList]
  /// when sorting by multiple columns.
  ///
  /// [offset] defines how many items to skip, after which the next one will be picked.
  ///
  /// ```dart
  /// var youngestPerson = await Persons.db.findFirstRow(
  ///   session,
  ///   where: (t) => t.lastName.equals('Jones'),
  ///   orderBy: (t) => t.age,
  /// );
  /// ```
  Future<ReconTransaction?> findFirstRow(
    _is.DatabaseSession session, {
    _is.WhereExpressionBuilder<ReconTransactionTable>? where,
    int? offset,
    _is.OrderByBuilder<ReconTransactionTable>? orderBy,
    _is.OrderByListBuilder<ReconTransactionTable>? orderByList,
    _is.Transaction? transaction,
    _is.LockMode? lockMode,
    _is.LockBehavior? lockBehavior,
  }) async {
    return session.db.findFirstRow<ReconTransaction>(
      where: where?.call(ReconTransaction.t),
      orderBy: orderBy?.call(ReconTransaction.t),
      orderByList: orderByList?.call(ReconTransaction.t),
      offset: offset,
      transaction: transaction,
      lockMode: lockMode,
      lockBehavior: lockBehavior,
    );
  }

  /// Finds a single [ReconTransaction] by its [id] or null if no such row exists.
  Future<ReconTransaction?> findById(
    _is.DatabaseSession session,
    int id, {
    _is.Transaction? transaction,
    _is.LockMode? lockMode,
    _is.LockBehavior? lockBehavior,
  }) async {
    return session.db.findById<ReconTransaction>(
      id,
      transaction: transaction,
      lockMode: lockMode,
      lockBehavior: lockBehavior,
    );
  }

  /// Inserts all [ReconTransaction]s in the list and returns the inserted rows.
  ///
  /// The returned [ReconTransaction]s will have their `id` fields set.
  ///
  /// This is an atomic operation, meaning that if one of the rows fails to
  /// insert, none of the rows will be inserted.
  ///
  /// If [ignoreConflicts] is set to `true`, rows that conflict with existing
  /// rows are silently skipped, and only the successfully inserted rows are
  /// returned.
  ///
  /// If [noReturn] is set to `true`, the inserted rows are not read back from
  /// the database and an empty list is returned. This avoids the overhead of
  /// transferring and deserializing the rows when the result is not needed.
  Future<List<ReconTransaction>> insert(
    _is.DatabaseSession session,
    List<ReconTransaction> rows, {
    _is.Transaction? transaction,
    bool ignoreConflicts = false,
    bool noReturn = false,
  }) async {
    return session.db.insert<ReconTransaction>(
      rows,
      transaction: transaction,
      ignoreConflicts: ignoreConflicts,
      noReturn: noReturn,
    );
  }

  /// Inserts a single [ReconTransaction] and returns the inserted row.
  ///
  /// The returned [ReconTransaction] will have its `id` field set.
  Future<ReconTransaction> insertRow(
    _is.DatabaseSession session,
    ReconTransaction row, {
    _is.Transaction? transaction,
  }) async {
    return session.db.insertRow<ReconTransaction>(
      row,
      transaction: transaction,
    );
  }

  /// Upserts all [ReconTransaction]s in the list and returns the resulting rows.
  ///
  /// If a row conflicts on the given [conflictColumns], the existing row is
  /// updated with the new values. Otherwise, a new row is inserted.
  ///
  /// If [updateColumns] is provided, only those columns will be updated on
  /// conflict. If null, all non-conflict, non-id columns are updated.
  ///
  /// If [updateWhere] is provided, the update only applies to rows matching the
  /// given expression. Conflicting rows that don't match are skipped and not
  /// returned, so the resulting list may be shorter than [rows].
  ///
  /// The returned [ReconTransaction]s will have their `id` fields set.
  ///
  /// This is an atomic operation, meaning that if one of the rows fails,
  /// none of the rows will be affected.
  ///
  /// If [noReturn] is set to `true`, the resulting rows are not read back from
  /// the database and an empty list is returned. This avoids the overhead of
  /// transferring and deserializing the rows when the result is not needed.
  Future<List<ReconTransaction>> upsert(
    _is.DatabaseSession session,
    List<ReconTransaction> rows, {
    required _is.ColumnSelections<ReconTransactionTable> conflictColumns,
    _is.ColumnSelections<ReconTransactionTable>? updateColumns,
    _is.WhereExpressionBuilder<ReconTransactionTable>? updateWhere,
    _is.Transaction? transaction,
    bool noReturn = false,
  }) async {
    return session.db.upsert<ReconTransaction>(
      rows,
      conflictColumns: conflictColumns(ReconTransaction.t),
      updateColumns: updateColumns?.call(ReconTransaction.t),
      updateWhere: updateWhere?.call(ReconTransaction.t),
      transaction: transaction,
      noReturn: noReturn,
    );
  }

  /// Upserts a single [ReconTransaction] and returns the resulting row.
  ///
  /// If the row conflicts on the given [conflictColumns], the existing row is
  /// updated. Otherwise, a new row is inserted.
  ///
  /// If [updateColumns] is provided, only those columns will be updated on
  /// conflict. If null, all non-conflict, non-id columns are updated.
  ///
  /// If [updateWhere] is provided, the update only applies when the existing
  /// row matches the expression. Returns `null` if no row was affected — for
  /// example when [updateWhere] does not match the conflicting row.
  ///
  /// The returned [ReconTransaction] will have its `id` field set.
  Future<ReconTransaction?> upsertRow(
    _is.DatabaseSession session,
    ReconTransaction row, {
    required _is.ColumnSelections<ReconTransactionTable> conflictColumns,
    _is.ColumnSelections<ReconTransactionTable>? updateColumns,
    _is.WhereExpressionBuilder<ReconTransactionTable>? updateWhere,
    _is.Transaction? transaction,
  }) async {
    return session.db.upsertRow<ReconTransaction>(
      row,
      conflictColumns: conflictColumns(ReconTransaction.t),
      updateColumns: updateColumns?.call(ReconTransaction.t),
      updateWhere: updateWhere?.call(ReconTransaction.t),
      transaction: transaction,
    );
  }

  /// Updates all [ReconTransaction]s in the list and returns the updated rows. If
  /// [columns] is provided, only those columns will be updated. Defaults to
  /// all columns.
  /// This is an atomic operation, meaning that if one of the rows fails to
  /// update, none of the rows will be updated.
  ///
  /// If [noReturn] is set to `true`, the updated rows are not read back from
  /// the database and an empty list is returned. This avoids the overhead of
  /// transferring and deserializing the rows when the result is not needed.
  Future<List<ReconTransaction>> update(
    _is.DatabaseSession session,
    List<ReconTransaction> rows, {
    _is.ColumnSelections<ReconTransactionTable>? columns,
    _is.Transaction? transaction,
    bool noReturn = false,
  }) async {
    return session.db.update<ReconTransaction>(
      rows,
      columns: columns?.call(ReconTransaction.t),
      transaction: transaction,
      noReturn: noReturn,
    );
  }

  /// Updates a single [ReconTransaction]. The row needs to have its id set.
  /// Optionally, a list of [columns] can be provided to only update those
  /// columns. Defaults to all columns.
  Future<ReconTransaction> updateRow(
    _is.DatabaseSession session,
    ReconTransaction row, {
    _is.ColumnSelections<ReconTransactionTable>? columns,
    _is.Transaction? transaction,
  }) async {
    return session.db.updateRow<ReconTransaction>(
      row,
      columns: columns?.call(ReconTransaction.t),
      transaction: transaction,
    );
  }

  /// Updates a single [ReconTransaction] by its [id] with the specified [columnValues].
  /// Returns the updated row or null if no row with the given id exists.
  Future<ReconTransaction?> updateById(
    _is.DatabaseSession session,
    int id, {
    required _is.ColumnValueListBuilder<ReconTransactionUpdateTable>
    columnValues,
    _is.Transaction? transaction,
  }) async {
    return session.db.updateById<ReconTransaction>(
      id,
      columnValues: columnValues(ReconTransaction.t.updateTable),
      transaction: transaction,
    );
  }

  /// Updates all [ReconTransaction]s matching the [where] expression with the specified [columnValues].
  /// Returns the list of updated rows.
  ///
  /// If [noReturn] is set to `true`, the updated rows are not read back from
  /// the database and an empty list is returned. This avoids the overhead of
  /// transferring and deserializing the rows when the result is not needed.
  Future<List<ReconTransaction>> updateWhere(
    _is.DatabaseSession session, {
    required _is.ColumnValueListBuilder<ReconTransactionUpdateTable>
    columnValues,
    required _is.WhereExpressionBuilder<ReconTransactionTable> where,
    int? limit,
    int? offset,
    _is.OrderByBuilder<ReconTransactionTable>? orderBy,
    _is.OrderByListBuilder<ReconTransactionTable>? orderByList,
    _is.Transaction? transaction,
    bool noReturn = false,
  }) async {
    return session.db.updateWhere<ReconTransaction>(
      columnValues: columnValues(ReconTransaction.t.updateTable),
      where: where(ReconTransaction.t),
      limit: limit,
      offset: offset,
      orderBy: orderBy?.call(ReconTransaction.t),
      orderByList: orderByList?.call(ReconTransaction.t),
      transaction: transaction,
      noReturn: noReturn,
    );
  }

  /// Deletes all [ReconTransaction]s in the list and returns the deleted rows.
  ///
  /// To specify the order of the returned rows use [orderBy] or [orderByList]
  /// when sorting by multiple columns.
  ///
  /// This is an atomic operation, meaning that if one of the rows fail to
  /// be deleted, none of the rows will be deleted.
  ///
  /// If [noReturn] is set to `true`, the deleted rows are not read back from
  /// the database and an empty list is returned. This avoids the overhead of
  /// transferring and deserializing the rows when the result is not needed.
  Future<List<ReconTransaction>> delete(
    _is.DatabaseSession session,
    List<ReconTransaction> rows, {
    _is.OrderByBuilder<ReconTransactionTable>? orderBy,
    _is.OrderByListBuilder<ReconTransactionTable>? orderByList,
    _is.Transaction? transaction,
    bool noReturn = false,
  }) async {
    return session.db.delete<ReconTransaction>(
      rows,
      orderBy: orderBy?.call(ReconTransaction.t),
      orderByList: orderByList?.call(ReconTransaction.t),
      transaction: transaction,
      noReturn: noReturn,
    );
  }

  /// Deletes a single [ReconTransaction].
  Future<ReconTransaction> deleteRow(
    _is.DatabaseSession session,
    ReconTransaction row, {
    _is.Transaction? transaction,
  }) async {
    return session.db.deleteRow<ReconTransaction>(
      row,
      transaction: transaction,
    );
  }

  /// Deletes all rows matching the [where] expression.
  ///
  /// To specify the order of the returned rows use [orderBy] or [orderByList]
  /// when sorting by multiple columns.
  ///
  /// If [noReturn] is set to `true`, the deleted rows are not read back from
  /// the database and an empty list is returned. This avoids the overhead of
  /// transferring and deserializing the rows when the result is not needed.
  Future<List<ReconTransaction>> deleteWhere(
    _is.DatabaseSession session, {
    required _is.WhereExpressionBuilder<ReconTransactionTable> where,
    _is.OrderByBuilder<ReconTransactionTable>? orderBy,
    _is.OrderByListBuilder<ReconTransactionTable>? orderByList,
    _is.Transaction? transaction,
    bool noReturn = false,
  }) async {
    return session.db.deleteWhere<ReconTransaction>(
      where: where(ReconTransaction.t),
      orderBy: orderBy?.call(ReconTransaction.t),
      orderByList: orderByList?.call(ReconTransaction.t),
      transaction: transaction,
      noReturn: noReturn,
    );
  }

  /// Counts the number of rows matching the [where] expression. If omitted,
  /// will return the count of all rows in the table.
  Future<int> count(
    _is.DatabaseSession session, {
    _is.WhereExpressionBuilder<ReconTransactionTable>? where,
    int? limit,
    _is.Transaction? transaction,
  }) async {
    return session.db.count<ReconTransaction>(
      where: where?.call(ReconTransaction.t),
      limit: limit,
      transaction: transaction,
    );
  }

  /// Acquires row-level locks on [ReconTransaction] rows matching the [where] expression.
  Future<void> lockRows(
    _is.DatabaseSession session, {
    required _is.WhereExpressionBuilder<ReconTransactionTable> where,
    required _is.LockMode lockMode,
    required _is.Transaction transaction,
    _is.LockBehavior lockBehavior = _is.LockBehavior.wait,
  }) async {
    return session.db.lockRows<ReconTransaction>(
      where: where(ReconTransaction.t),
      lockMode: lockMode,
      lockBehavior: lockBehavior,
      transaction: transaction,
    );
  }
}
