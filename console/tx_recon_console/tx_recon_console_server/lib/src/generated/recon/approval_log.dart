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

/// Maker-checker record for an approved exception.
abstract class ApprovalLog
    implements _is.TableRow<int?>, _is.ProtocolSerialization {
  ApprovalLog._({
    this.id,
    required this.txnId,
    required this.reason,
    required this.approvedAt,
  });

  factory ApprovalLog({
    int? id,
    required String txnId,
    required String reason,
    required DateTime approvedAt,
  }) = _ApprovalLogImpl;

  factory ApprovalLog.fromJson(Map<String, dynamic> jsonSerialization) {
    return ApprovalLog(
      id: jsonSerialization['id'] as int?,
      txnId: jsonSerialization['txnId'] as String,
      reason: jsonSerialization['reason'] as String,
      approvedAt: _is.DateTimeJsonExtension.fromJson(
        jsonSerialization['approvedAt'],
      ),
    );
  }

  static final t = ApprovalLogTable();

  static const db = ApprovalLogRepository._();

  @override
  int? id;

  String txnId;

  String reason;

  DateTime approvedAt;

  @override
  _is.Table<int?> get table => t;

  /// Returns a shallow copy of this [ApprovalLog]
  /// with some or all fields replaced by the given arguments.
  @_is.useResult
  ApprovalLog copyWith({
    int? id,
    String? txnId,
    String? reason,
    DateTime? approvedAt,
  });
  @override
  Map<String, dynamic> toJson() {
    return {
      '__className__': 'ApprovalLog',
      if (id != null) 'id': id,
      'txnId': txnId,
      'reason': reason,
      'approvedAt': approvedAt.toJson(),
    };
  }

  @override
  Map<String, dynamic> toJsonForProtocol() {
    return {
      '__className__': 'ApprovalLog',
      if (id != null) 'id': id,
      'txnId': txnId,
      'reason': reason,
      'approvedAt': approvedAt.toJson(),
    };
  }

  static ApprovalLogInclude include() {
    return ApprovalLogInclude._();
  }

  static ApprovalLogIncludeList includeList({
    _is.WhereExpressionBuilder<ApprovalLogTable>? where,
    int? limit,
    int? offset,
    _is.OrderByBuilder<ApprovalLogTable>? orderBy,
    _is.OrderByListBuilder<ApprovalLogTable>? orderByList,
    ApprovalLogInclude? include,
  }) {
    return ApprovalLogIncludeList._(
      where: where,
      limit: limit,
      offset: offset,
      orderBy: orderBy?.call(ApprovalLog.t),
      orderByList: orderByList?.call(ApprovalLog.t),
      include: include,
    );
  }

  @override
  String toString() {
    return _is.SerializationManager.encode(this);
  }
}

class _Undefined {}

class _ApprovalLogImpl extends ApprovalLog {
  _ApprovalLogImpl({
    int? id,
    required String txnId,
    required String reason,
    required DateTime approvedAt,
  }) : super._(
         id: id,
         txnId: txnId,
         reason: reason,
         approvedAt: approvedAt,
       );

  /// Returns a shallow copy of this [ApprovalLog]
  /// with some or all fields replaced by the given arguments.
  @_is.useResult
  @override
  ApprovalLog copyWith({
    Object? id = _Undefined,
    String? txnId,
    String? reason,
    DateTime? approvedAt,
  }) {
    return ApprovalLog(
      id: id is int? ? id : this.id,
      txnId: txnId ?? this.txnId,
      reason: reason ?? this.reason,
      approvedAt: approvedAt ?? this.approvedAt,
    );
  }
}

class ApprovalLogUpdateTable extends _is.UpdateTable<ApprovalLogTable> {
  ApprovalLogUpdateTable(super.table);

  _is.ColumnValue<String, String> txnId(String value) => _is.ColumnValue(
    table.txnId,
    value,
  );

  _is.ColumnValue<String, String> reason(String value) => _is.ColumnValue(
    table.reason,
    value,
  );

  _is.ColumnValue<DateTime, DateTime> approvedAt(DateTime value) =>
      _is.ColumnValue(
        table.approvedAt,
        value,
      );
}

class ApprovalLogTable extends _is.Table<int?> {
  ApprovalLogTable({super.tableRelation}) : super(tableName: 'approval_log') {
    updateTable = ApprovalLogUpdateTable(this);
    txnId = _is.ColumnString(
      'txnId',
      this,
    );
    reason = _is.ColumnString(
      'reason',
      this,
    );
    approvedAt = _is.ColumnDateTime(
      'approvedAt',
      this,
    );
  }

  late final ApprovalLogUpdateTable updateTable;

  late final _is.ColumnString txnId;

  late final _is.ColumnString reason;

  late final _is.ColumnDateTime approvedAt;

  @override
  List<_is.Column> get columns => [
    id,
    txnId,
    reason,
    approvedAt,
  ];
}

class ApprovalLogInclude extends _is.IncludeObject {
  ApprovalLogInclude._();

  @override
  Map<String, _is.Include?> get includes => {};

  @override
  _is.Table<int?> get table => ApprovalLog.t;
}

class ApprovalLogIncludeList extends _is.IncludeList {
  ApprovalLogIncludeList._({
    _is.WhereExpressionBuilder<ApprovalLogTable>? where,
    super.limit,
    super.offset,
    super.orderBy,
    super.orderByList,
    super.include,
  }) {
    super.where = where?.call(ApprovalLog.t);
  }

  @override
  Map<String, _is.Include?> get includes => include?.includes ?? {};

  @override
  _is.Table<int?> get table => ApprovalLog.t;
}

class ApprovalLogRepository {
  const ApprovalLogRepository._();

  /// Returns a list of [ApprovalLog]s matching the given query parameters.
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
  Future<List<ApprovalLog>> find(
    _is.DatabaseSession session, {
    _is.WhereExpressionBuilder<ApprovalLogTable>? where,
    int? limit,
    int? offset,
    _is.OrderByBuilder<ApprovalLogTable>? orderBy,
    _is.OrderByListBuilder<ApprovalLogTable>? orderByList,
    _is.Transaction? transaction,
    _is.LockMode? lockMode,
    _is.LockBehavior? lockBehavior,
  }) async {
    return session.db.find<ApprovalLog>(
      where: where?.call(ApprovalLog.t),
      orderBy: orderBy?.call(ApprovalLog.t),
      orderByList: orderByList?.call(ApprovalLog.t),
      limit: limit,
      offset: offset,
      transaction: transaction,
      lockMode: lockMode,
      lockBehavior: lockBehavior,
    );
  }

  /// Emits [ApprovalLog]s matching the given query parameters every time the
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
  /// to that set. Pass [Table] instances such as `ApprovalLog.t`.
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
  _ida.Stream<List<ApprovalLog>> watch(
    _is.DatabaseSession session, {
    _is.WhereExpressionBuilder<ApprovalLogTable>? where,
    int? limit,
    int? offset,
    _is.OrderByBuilder<ApprovalLogTable>? orderBy,
    _is.OrderByListBuilder<ApprovalLogTable>? orderByList,
    Duration? throttle = const Duration(milliseconds: 30),
    Iterable<_is.Table>? alsoTriggerOnTables,
  }) {
    return session.db.watch<ApprovalLog>(
      where: where?.call(ApprovalLog.t),
      orderBy: orderBy?.call(ApprovalLog.t),
      orderByList: orderByList?.call(ApprovalLog.t),
      limit: limit,
      offset: offset,
      throttle: throttle,
      alsoTriggerOnTables: alsoTriggerOnTables,
    );
  }

  /// Returns the first matching [ApprovalLog] matching the given query parameters.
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
  Future<ApprovalLog?> findFirstRow(
    _is.DatabaseSession session, {
    _is.WhereExpressionBuilder<ApprovalLogTable>? where,
    int? offset,
    _is.OrderByBuilder<ApprovalLogTable>? orderBy,
    _is.OrderByListBuilder<ApprovalLogTable>? orderByList,
    _is.Transaction? transaction,
    _is.LockMode? lockMode,
    _is.LockBehavior? lockBehavior,
  }) async {
    return session.db.findFirstRow<ApprovalLog>(
      where: where?.call(ApprovalLog.t),
      orderBy: orderBy?.call(ApprovalLog.t),
      orderByList: orderByList?.call(ApprovalLog.t),
      offset: offset,
      transaction: transaction,
      lockMode: lockMode,
      lockBehavior: lockBehavior,
    );
  }

  /// Finds a single [ApprovalLog] by its [id] or null if no such row exists.
  Future<ApprovalLog?> findById(
    _is.DatabaseSession session,
    int id, {
    _is.Transaction? transaction,
    _is.LockMode? lockMode,
    _is.LockBehavior? lockBehavior,
  }) async {
    return session.db.findById<ApprovalLog>(
      id,
      transaction: transaction,
      lockMode: lockMode,
      lockBehavior: lockBehavior,
    );
  }

  /// Inserts all [ApprovalLog]s in the list and returns the inserted rows.
  ///
  /// The returned [ApprovalLog]s will have their `id` fields set.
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
  Future<List<ApprovalLog>> insert(
    _is.DatabaseSession session,
    List<ApprovalLog> rows, {
    _is.Transaction? transaction,
    bool ignoreConflicts = false,
    bool noReturn = false,
  }) async {
    return session.db.insert<ApprovalLog>(
      rows,
      transaction: transaction,
      ignoreConflicts: ignoreConflicts,
      noReturn: noReturn,
    );
  }

  /// Inserts a single [ApprovalLog] and returns the inserted row.
  ///
  /// The returned [ApprovalLog] will have its `id` field set.
  Future<ApprovalLog> insertRow(
    _is.DatabaseSession session,
    ApprovalLog row, {
    _is.Transaction? transaction,
  }) async {
    return session.db.insertRow<ApprovalLog>(
      row,
      transaction: transaction,
    );
  }

  /// Upserts all [ApprovalLog]s in the list and returns the resulting rows.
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
  /// The returned [ApprovalLog]s will have their `id` fields set.
  ///
  /// This is an atomic operation, meaning that if one of the rows fails,
  /// none of the rows will be affected.
  ///
  /// If [noReturn] is set to `true`, the resulting rows are not read back from
  /// the database and an empty list is returned. This avoids the overhead of
  /// transferring and deserializing the rows when the result is not needed.
  Future<List<ApprovalLog>> upsert(
    _is.DatabaseSession session,
    List<ApprovalLog> rows, {
    required _is.ColumnSelections<ApprovalLogTable> conflictColumns,
    _is.ColumnSelections<ApprovalLogTable>? updateColumns,
    _is.WhereExpressionBuilder<ApprovalLogTable>? updateWhere,
    _is.Transaction? transaction,
    bool noReturn = false,
  }) async {
    return session.db.upsert<ApprovalLog>(
      rows,
      conflictColumns: conflictColumns(ApprovalLog.t),
      updateColumns: updateColumns?.call(ApprovalLog.t),
      updateWhere: updateWhere?.call(ApprovalLog.t),
      transaction: transaction,
      noReturn: noReturn,
    );
  }

  /// Upserts a single [ApprovalLog] and returns the resulting row.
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
  /// The returned [ApprovalLog] will have its `id` field set.
  Future<ApprovalLog?> upsertRow(
    _is.DatabaseSession session,
    ApprovalLog row, {
    required _is.ColumnSelections<ApprovalLogTable> conflictColumns,
    _is.ColumnSelections<ApprovalLogTable>? updateColumns,
    _is.WhereExpressionBuilder<ApprovalLogTable>? updateWhere,
    _is.Transaction? transaction,
  }) async {
    return session.db.upsertRow<ApprovalLog>(
      row,
      conflictColumns: conflictColumns(ApprovalLog.t),
      updateColumns: updateColumns?.call(ApprovalLog.t),
      updateWhere: updateWhere?.call(ApprovalLog.t),
      transaction: transaction,
    );
  }

  /// Updates all [ApprovalLog]s in the list and returns the updated rows. If
  /// [columns] is provided, only those columns will be updated. Defaults to
  /// all columns.
  /// This is an atomic operation, meaning that if one of the rows fails to
  /// update, none of the rows will be updated.
  ///
  /// If [noReturn] is set to `true`, the updated rows are not read back from
  /// the database and an empty list is returned. This avoids the overhead of
  /// transferring and deserializing the rows when the result is not needed.
  Future<List<ApprovalLog>> update(
    _is.DatabaseSession session,
    List<ApprovalLog> rows, {
    _is.ColumnSelections<ApprovalLogTable>? columns,
    _is.Transaction? transaction,
    bool noReturn = false,
  }) async {
    return session.db.update<ApprovalLog>(
      rows,
      columns: columns?.call(ApprovalLog.t),
      transaction: transaction,
      noReturn: noReturn,
    );
  }

  /// Updates a single [ApprovalLog]. The row needs to have its id set.
  /// Optionally, a list of [columns] can be provided to only update those
  /// columns. Defaults to all columns.
  Future<ApprovalLog> updateRow(
    _is.DatabaseSession session,
    ApprovalLog row, {
    _is.ColumnSelections<ApprovalLogTable>? columns,
    _is.Transaction? transaction,
  }) async {
    return session.db.updateRow<ApprovalLog>(
      row,
      columns: columns?.call(ApprovalLog.t),
      transaction: transaction,
    );
  }

  /// Updates a single [ApprovalLog] by its [id] with the specified [columnValues].
  /// Returns the updated row or null if no row with the given id exists.
  Future<ApprovalLog?> updateById(
    _is.DatabaseSession session,
    int id, {
    required _is.ColumnValueListBuilder<ApprovalLogUpdateTable> columnValues,
    _is.Transaction? transaction,
  }) async {
    return session.db.updateById<ApprovalLog>(
      id,
      columnValues: columnValues(ApprovalLog.t.updateTable),
      transaction: transaction,
    );
  }

  /// Updates all [ApprovalLog]s matching the [where] expression with the specified [columnValues].
  /// Returns the list of updated rows.
  ///
  /// If [noReturn] is set to `true`, the updated rows are not read back from
  /// the database and an empty list is returned. This avoids the overhead of
  /// transferring and deserializing the rows when the result is not needed.
  Future<List<ApprovalLog>> updateWhere(
    _is.DatabaseSession session, {
    required _is.ColumnValueListBuilder<ApprovalLogUpdateTable> columnValues,
    required _is.WhereExpressionBuilder<ApprovalLogTable> where,
    int? limit,
    int? offset,
    _is.OrderByBuilder<ApprovalLogTable>? orderBy,
    _is.OrderByListBuilder<ApprovalLogTable>? orderByList,
    _is.Transaction? transaction,
    bool noReturn = false,
  }) async {
    return session.db.updateWhere<ApprovalLog>(
      columnValues: columnValues(ApprovalLog.t.updateTable),
      where: where(ApprovalLog.t),
      limit: limit,
      offset: offset,
      orderBy: orderBy?.call(ApprovalLog.t),
      orderByList: orderByList?.call(ApprovalLog.t),
      transaction: transaction,
      noReturn: noReturn,
    );
  }

  /// Deletes all [ApprovalLog]s in the list and returns the deleted rows.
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
  Future<List<ApprovalLog>> delete(
    _is.DatabaseSession session,
    List<ApprovalLog> rows, {
    _is.OrderByBuilder<ApprovalLogTable>? orderBy,
    _is.OrderByListBuilder<ApprovalLogTable>? orderByList,
    _is.Transaction? transaction,
    bool noReturn = false,
  }) async {
    return session.db.delete<ApprovalLog>(
      rows,
      orderBy: orderBy?.call(ApprovalLog.t),
      orderByList: orderByList?.call(ApprovalLog.t),
      transaction: transaction,
      noReturn: noReturn,
    );
  }

  /// Deletes a single [ApprovalLog].
  Future<ApprovalLog> deleteRow(
    _is.DatabaseSession session,
    ApprovalLog row, {
    _is.Transaction? transaction,
  }) async {
    return session.db.deleteRow<ApprovalLog>(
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
  Future<List<ApprovalLog>> deleteWhere(
    _is.DatabaseSession session, {
    required _is.WhereExpressionBuilder<ApprovalLogTable> where,
    _is.OrderByBuilder<ApprovalLogTable>? orderBy,
    _is.OrderByListBuilder<ApprovalLogTable>? orderByList,
    _is.Transaction? transaction,
    bool noReturn = false,
  }) async {
    return session.db.deleteWhere<ApprovalLog>(
      where: where(ApprovalLog.t),
      orderBy: orderBy?.call(ApprovalLog.t),
      orderByList: orderByList?.call(ApprovalLog.t),
      transaction: transaction,
      noReturn: noReturn,
    );
  }

  /// Counts the number of rows matching the [where] expression. If omitted,
  /// will return the count of all rows in the table.
  Future<int> count(
    _is.DatabaseSession session, {
    _is.WhereExpressionBuilder<ApprovalLogTable>? where,
    int? limit,
    _is.Transaction? transaction,
  }) async {
    return session.db.count<ApprovalLog>(
      where: where?.call(ApprovalLog.t),
      limit: limit,
      transaction: transaction,
    );
  }

  /// Acquires row-level locks on [ApprovalLog] rows matching the [where] expression.
  Future<void> lockRows(
    _is.DatabaseSession session, {
    required _is.WhereExpressionBuilder<ApprovalLogTable> where,
    required _is.LockMode lockMode,
    required _is.Transaction transaction,
    _is.LockBehavior lockBehavior = _is.LockBehavior.wait,
  }) async {
    return session.db.lockRows<ApprovalLog>(
      where: where(ApprovalLog.t),
      lockMode: lockMode,
      lockBehavior: lockBehavior,
      transaction: transaction,
    );
  }
}
