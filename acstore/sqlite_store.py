"""SQLite-based attribute container store."""

import ast
import contextlib
import itertools
import json
import os
import pathlib
import re
import sqlite3

from acstore import interface
from acstore.containers import interface as containers_interface
from acstore.helpers import schema as schema_helper


class PythonAST2SQLHelper:
    """Converts Python AST to SQL."""

    _BOOLEAN_OPERATORS = {ast.And: " AND ", ast.Or: " OR "}

    _COMPARE_OPERATORS = {ast.Eq: " = ", ast.NotEq: " <> "}

    _UNARY_OPERATORS = {ast.UAdd: "", ast.USub: "-"}

    def _ConvertBoolOperation(self, ast_node, parameters=None):
        """Converts an AST boolean operation node to SQL.

        Args:
          ast_node (ast.AST): AST node.
          parameters (Optional[list[object]]): list to collect bound SQL
              parameters into. If None, values are formatted as SQL literals.

        Returns:
          str: SQL statement.

        Raises:
          TypeError: if the type of node is not supported.
        """
        sql_operator = self._BOOLEAN_OPERATORS.get(type(ast_node.op))
        if sql_operator is None:
            raise TypeError(ast_node)

        values = []
        for value in ast_node.values:
            if not isinstance(value, (ast.BoolOp, ast.Compare)):
                raise TypeError(value)

            values.append(self.ConvertNode(value, parameters=parameters))

        sql_expression = sql_operator.join(values)
        return f"({sql_expression:s})"

    def _ConvertCompare(self, ast_node, parameters=None):
        """Converts an AST compare node to SQL.

        Args:
          ast_node (ast.AST): AST node.
          parameters (Optional[list[object]]): list to collect bound SQL
              parameters into. If None, values are formatted as SQL literals.

        Returns:
          str: SQL statement.

        Raises:
          TypeError: if the type of node is not supported.
        """
        if len(ast_node.ops) != 1:
            raise TypeError(ast_node)

        sql_operator = self._COMPARE_OPERATORS.get(type(ast_node.ops[0]))
        if sql_operator is None:
            raise TypeError(ast_node)

        if len(ast_node.comparators) != 1:
            raise TypeError(ast_node)

        sql_left = self.ConvertNode(ast_node.left, parameters=parameters)
        sql_right = self.ConvertNode(ast_node.comparators[0], parameters=parameters)

        return sql_operator.join([sql_left, sql_right])

    def _ConvertConstant(self, ast_node, parameters=None):
        """Converts an AST constant node to SQL.

        Args:
          ast_node (ast.AST): AST node.
          parameters (Optional[list[object]]): list to collect bound SQL
              parameters into. If None, values are formatted as SQL literals.

        Returns:
          str: SQL statement or parameter placeholder.

        Raises:
          TypeError: if the type of constant is not supported.
        """
        value = ast_node.value
        if isinstance(value, bool):
            value = int(value)
        elif not isinstance(value, (int, float, str)):
            raise TypeError(ast_node)

        if parameters is not None:
            parameters.append(value)
            return "?"

        if isinstance(value, str):
            escaped_value = value.replace("'", "''")
            return f"'{escaped_value:s}'"

        return str(value)

    def _ConvertUnaryOperation(self, ast_node, parameters=None):
        """Converts an AST unary operation node to SQL.

        Only unary plus and minus applied to a numeric constant are supported,
        such as the negative numbers in a filter expression.

        Args:
          ast_node (ast.AST): AST node.
          parameters (Optional[list[object]]): list to collect bound SQL
              parameters into. If None, values are formatted as SQL literals.

        Returns:
          str: SQL statement or parameter placeholder.

        Raises:
          TypeError: if the type of node is not supported.
        """
        sql_operator = self._UNARY_OPERATORS.get(type(ast_node.op))
        if sql_operator is None:
            raise TypeError(ast_node)

        operand = ast_node.operand
        # Note that bool is a subclass of int.
        if (
            not isinstance(operand, ast.Constant)
            or isinstance(operand.value, bool)
            or not isinstance(operand.value, (int, float))
        ):
            raise TypeError(ast_node)

        if parameters is not None:
            value = -operand.value if sql_operator == "-" else operand.value
            parameters.append(value)
            return "?"

        return f"{sql_operator:s}{operand.value!s}"

    _CONVERT_METHODS = {
        ast.BoolOp: _ConvertBoolOperation,
        ast.Compare: _ConvertCompare,
        ast.Constant: _ConvertConstant,
        ast.Name: lambda _, ast_node, parameters=None: f"`{ast_node.id:s}`",
        ast.UnaryOp: _ConvertUnaryOperation,
    }

    def ConvertNode(self, ast_node, parameters=None):
        """Converts an AST node to SQL.

        Args:
          ast_node (ast.AST): AST node.
          parameters (Optional[list[object]]): list to collect bound SQL
              parameters into. If None, values are formatted as SQL literals.

        Returns:
          str: SQL statement.

        Raises:
          TypeError: if the type of node is not supported.
        """
        convert_method = self._CONVERT_METHODS.get(type(ast_node))
        if convert_method is None:
            raise TypeError(ast_node)

        return convert_method(self, ast_node, parameters=parameters)


class SQLiteAttributeSerializer(
    interface.AttributeSerializer
):  # pylint: disable=abstract-method
    """SQLite attribute serializer.

    An attribute serializer registered for the "sqlite" serialization method stores the
    values of a schema data type in a column of STORAGE_DATA_TYPE instead of as JSON in
    a TEXT column. STORAGE_DATA_TYPE must be BIGINT, BLOB, INTEGER, NUMERIC, REAL, TEXT
    or TIMESTAMP.
    """

    STORAGE_DATA_TYPE = "TEXT"


class SQLiteSchemaHelper:
    """SQLite schema helper."""

    _MAPPINGS = {
        "AttributeContainerIdentifier": "TEXT",
        "bool": "INTEGER",
        "int": "INTEGER",
        "str": "TEXT",
        "timestamp": "BIGINT",
    }

    _STORAGE_DATA_TYPES = frozenset(
        ("BIGINT", "BLOB", "INTEGER", "NUMERIC", "REAL", "TEXT", "TIMESTAMP")
    )

    def DeserializeValue(self, data_type, value):
        """Deserializes a value.

        Args:
          data_type (str): schema data type.
          value (object): serialized value.

        Returns:
          object: runtime value.

        Raises:
          OSError: if the schema data type is not supported.
        """
        if not schema_helper.SchemaHelper.HasDataType(data_type):
            raise OSError(f"Unsupported data type: {data_type:s}")

        if value is not None:
            if data_type == "AttributeContainerIdentifier":
                identifier = containers_interface.AttributeContainerIdentifier()
                identifier.CopyFromString(value)
                value = identifier

            elif data_type == "bool":
                value = bool(value)

            elif data_type not in self._MAPPINGS:
                serializers = schema_helper.SchemaHelper.GetAttributeSerializers(
                    data_type
                )
                serializer = serializers.get("sqlite")
                if serializer:
                    return serializer.DeserializeValue(value)

                serializer = serializers.get("json")
                if not serializer:
                    raise OSError(f"Unsupported data type: {data_type:s}")

                json_dict = json.loads(value)
                value = serializer.DeserializeValue(json_dict)

        return value

    def GetStorageDataType(self, data_type):
        """Retrieves the storage data type.

        Args:
          data_type (str): schema data type.

        Returns:
          str: corresponding SQLite data type, where TEXT is used if the attribute
              serializer has no storage data type.

        Raises:
          OSError: if the storage data type of the attribute serializer is not
              supported.
        """
        storage_data_type = self._MAPPINGS.get(data_type)
        if storage_data_type:
            return storage_data_type

        serializer = schema_helper.SchemaHelper.GetAttributeSerializer(
            data_type, "sqlite"
        )
        storage_data_type = getattr(serializer, "STORAGE_DATA_TYPE", None)
        if storage_data_type is None:
            return "TEXT"

        if (
            not isinstance(storage_data_type, str)
            or storage_data_type not in self._STORAGE_DATA_TYPES
        ):
            raise OSError(f"Unsupported storage data type: {storage_data_type!r}")

        return storage_data_type

    def SerializeValue(self, data_type, value):
        """Serializes a value.

        Args:
          data_type (str): schema data type.
          value (object): runtime value.

        Returns:
          object: serialized value.

        Raises:
          OSError: if the schema data type is not supported.
        """
        if not schema_helper.SchemaHelper.HasDataType(data_type):
            raise OSError(f"Unsupported data type: {data_type:s}")

        if value is not None:
            if data_type == "AttributeContainerIdentifier" and isinstance(
                value, containers_interface.AttributeContainerIdentifier
            ):
                value = value.CopyToString()

            elif data_type == "bool":
                value = int(value)

            elif data_type not in self._MAPPINGS:
                serializers = schema_helper.SchemaHelper.GetAttributeSerializers(
                    data_type
                )
                serializer = serializers.get("sqlite")
                if serializer:
                    return serializer.SerializeValue(value)

                serializer = serializers.get("json")
                if not serializer:
                    raise OSError(f"Unsupported data type: {data_type:s}")

                # JSON will not serialize certain runtime types like set, therefore
                # these are cast to list first.
                if isinstance(value, set):
                    value = list(value)

                json_dict = serializer.SerializeValue(value)
                if isinstance(json_dict, set):
                    json_dict = list(json_dict)

                return json.dumps(json_dict)

        return value


class SQLiteAttributeContainerStore(interface.AttributeContainerStoreWithReadCache):
    """SQLite-based attribute container store.

    Attributes:
      format_version (int): storage format version.
      serialization_format (str): serialization format.
    """

    _FORMAT_VERSION = 20230312

    # The earliest format version, stored in-file, that this class
    # is able to append (write).
    _APPEND_COMPATIBLE_FORMAT_VERSION = 20230312

    # The earliest format version, stored in-file, that this class
    # is able to upgrade (write new format features).
    _UPGRADE_COMPATIBLE_FORMAT_VERSION = 20230312

    # The earliest format version, stored in-file, that this class
    # is able to read.
    _READ_COMPATIBLE_FORMAT_VERSION = 20230312

    _CREATE_METADATA_TABLE_QUERY = "CREATE TABLE metadata (key TEXT, value TEXT);"

    _HAS_TABLE_QUERY = (
        "SELECT name FROM sqlite_master WHERE type = 'table' AND "
        "lower(name) = lower(?)"
    )

    _IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

    _IDENTIFIER_STRING_RE = re.compile(r"^([A-Za-z_][A-Za-z0-9_]*)[.]([1-9][0-9]*)\Z")

    _INSERT_METADATA_VALUE_QUERY = "INSERT INTO metadata (key, value) VALUES (?, ?)"

    _MAXIMUM_WRITE_CACHE_SIZE = 50

    _PASSTHROUGH_DATA_TYPES = frozenset(("int", "str", "timestamp"))

    def __init__(self):
        """Initializes a SQLite attribute container store."""
        super().__init__()
        self._ast_to_sql_helper = PythonAST2SQLHelper()
        self._cached_schemas = {}
        self._cached_select_row_queries = {}
        self._cached_update_queries = {}
        self._connection = None
        self._cursor = None
        self._existing_tables = set()
        self._is_open = False
        self._is_wal_mode = False
        self._loaded_container_types = set()
        self._read_only = True
        self._schema_helper = SQLiteSchemaHelper()
        self._write_cache = {}

        self.format_version = self._FORMAT_VERSION
        self.serialization_format = "json"

    def _CacheAttributeContainerForWrite(self, container_type, column_names, values):
        """Caches an attribute container for writing.

        Args:
          container_type (str): attribute container type.
          column_names (list[str]): names of the columns.
          values (list[str]): values for each of the columns.
        """
        lookup_type = container_type.lower()
        write_cache = self._write_cache.get(lookup_type)
        if write_cache is None:
            write_cache = [column_names]

        if len(write_cache) + 1 >= self._MAXIMUM_WRITE_CACHE_SIZE:
            self._FlushWriteCache(container_type, write_cache + [values])
            write_cache = [column_names]
        else:
            write_cache.append(values)

        self._write_cache[lookup_type] = write_cache

    @classmethod
    def _CheckStorageMetadata(cls, metadata_values, check_readable_only=False):
        """Checks the storage metadata.

        Args:
          metadata_values (dict[str, str]): metadata values per key.
          check_readable_only (Optional[bool]): whether the store should only be
              checked to see if it can be read. If False, the store will be checked
              to see if it can be read and written to.

        Raises:
          OSError: if the storage metadata is not supported.
        """
        format_version = metadata_values.get("format_version")

        if not format_version:
            raise OSError("Missing format version.")

        try:
            format_version = int(format_version, 10)
        except (TypeError, ValueError) as exception:
            raise OSError(f"Invalid format version: {format_version!s}") from exception

        if (
            not check_readable_only
            and format_version < cls._APPEND_COMPATIBLE_FORMAT_VERSION
        ):
            raise OSError(
                f"Format version: {format_version:d} is too old and can no longer "
                f"be written, minimum supported version: "
                f"{cls._APPEND_COMPATIBLE_FORMAT_VERSION:d}"
            )

        if format_version < cls._READ_COMPATIBLE_FORMAT_VERSION:
            raise OSError(
                f"Format version: {format_version:d} is too old and can no longer "
                f"be read, minimum supported version: "
                f"{cls._READ_COMPATIBLE_FORMAT_VERSION:d}"
            )

        if format_version > cls._FORMAT_VERSION:
            raise OSError(
                f"Format version: {format_version:d} is too new and not yet "
                f"supported, maximum supported version: {cls._FORMAT_VERSION:d}"
            )

        serialization_format = metadata_values.get("serialization_format")
        if serialization_format != "json":
            raise OSError(f"Unsupported serialization format: {serialization_format!s}")

        # Ensure format_version is an integer.
        metadata_values["format_version"] = format_version

    def _CommitWriteCache(self, container_type):
        """Commits the write cache for a specific type of attribute container.

        Args:
          container_type (str): attribute container type.
        """
        lookup_type = container_type.lower()
        write_cache = self._write_cache.get(lookup_type, [])
        if len(write_cache) > 1:
            self._FlushWriteCache(container_type, write_cache)
            del self._write_cache[lookup_type]

    def _CopyAttributeContainerRows(
        self, source_cursor, container_type, counts_and_offsets
    ):
        """Copies the rows of a specific type of attribute containers.

        Args:
          source_cursor (sqlite3.Cursor): cursor of the store to copy from.
          container_type (str): attribute container type.
          counts_and_offsets (dict[str, tuple[int, int]]): number of attribute
              containers that are copied and the offset of their new sequence
              numbers, per lower-case attribute container type.

        Raises:
          OSError: when there is an error querying an attribute container store, if
              the schemas differ, if a value cannot be mapped or if the number of
              copied rows does not match.
        """
        number_of_rows, offset = counts_and_offsets[container_type.lower()]

        if not self._HasTable(container_type):
            self._CreateAttributeContainerTable(container_type)

        column_names, column_types = self._GetCachedSchemaColumns(container_type)
        table_columns = self._GetTableColumns(self._cursor, container_type)
        source_table_columns = self._GetTableColumns(source_cursor, container_type)
        if source_table_columns != table_columns or set(table_columns) != {
            "_identifier",
            *column_names,
        }:
            raise OSError(
                f"Unable to copy attribute containers: {container_type:s} with "
                f"different schema"
            )

        # Only the values that can contain an identifier need to be mapped.
        mapped_columns = [
            (column_index, data_type)
            for column_index, (_, data_type) in enumerate(column_types, start=1)
            if data_type == "AttributeContainerIdentifier"
            or not schema_helper.SchemaHelper.HasDataType(data_type)
        ]

        quoted_table_name = self._QuoteIdentifier(container_type)
        quoted_column_names = [self._QuoteIdentifier(name) for name in column_names]
        column_names_string = ", ".join(["_identifier"] + quoted_column_names)
        values_string = ", ".join(["?"] * (len(column_names) + 1))

        source_cursor.execute(
            f"SELECT {column_names_string:s} FROM {quoted_table_name:s} "
            f"ORDER BY _identifier"
        )
        # Note that the rows are generated to prevent reading all of them in memory.
        self._cursor.executemany(
            f"INSERT INTO {quoted_table_name:s} ({column_names_string:s}) "
            f"VALUES ({values_string:s})",
            self._GetMappedRows(
                source_cursor,
                container_type,
                offset,
                mapped_columns,
                counts_and_offsets,
            ),
        )
        if self._cursor.rowcount != number_of_rows:
            raise OSError(
                f"Mismatch in number of copied attribute containers: "
                f"{container_type:s}, expected: {number_of_rows:d}, copied: "
                f"{self._cursor.rowcount:d}"
            )

    def _CreateAttributeContainerFromRow(
        self,
        container_type,
        column_names,
        row,
        first_column_index,
        column_types=None,
    ):
        """Creates an attribute container of a row in the database.

        Args:
          container_type (str): attribute container type.
          column_names (list[str]): names of the columns selected.
          row (sqlite3.Row): row as a result from a SELECT query.
          first_column_index (int): index of the first column in row.
          column_types (Optional[list[tuple[str, str]]]): pre-resolved column name
              and data type pairs.

        Returns:
          AttributeContainer: attribute container.

        Raises:
          OSError: when there is an error querying the attribute container store
              or if an unsupported attribute container is provided.
        """
        if column_types is None:
            _, default_column_types = self._GetCachedSchemaColumns(container_type)
            schema = dict(default_column_types)
            column_types = [(name, schema[name]) for name in column_names]

        container = self._containers_manager.CreateAttributeContainer(container_type)
        identifier_class = containers_interface.AttributeContainerIdentifier
        passthrough_types = self._PASSTHROUGH_DATA_TYPES

        for column_index, (name, data_type) in enumerate(column_types):
            row_value = row[first_column_index + column_index]
            if row_value is not None:
                if data_type in passthrough_types:
                    attribute_value = row_value
                elif data_type == "bool":
                    attribute_value = bool(row_value)
                elif data_type == "AttributeContainerIdentifier":
                    identifier = identifier_class()
                    identifier.CopyFromString(row_value)
                    attribute_value = identifier
                else:
                    try:
                        attribute_value = self._schema_helper.DeserializeValue(
                            data_type, row_value
                        )
                    except OSError as exception:
                        raise OSError(
                            f"Unsupported attribute container type: {container_type:s} "
                            f"attribute: {name:s} data type: {data_type:s}"
                        ) from exception

                setattr(container, name, attribute_value)

        return container

    def _CreateAttributeContainerTable(self, container_type):
        """Creates a table for a specific attribute container type.

        Args:
          container_type (str): attribute container type.

        Raises:
          OSError: when there is an error querying the attribute container store
              or if an unsupported attribute container is provided.
        """
        _, column_types = self._GetCachedSchemaColumns(container_type)

        column_definitions = ["_identifier INTEGER PRIMARY KEY AUTOINCREMENT"]

        for name, data_type in column_types:
            quoted_name = self._QuoteIdentifier(name)
            try:
                storage_data_type = self._schema_helper.GetStorageDataType(data_type)
            except OSError as exception:
                raise OSError(
                    f"Unsupported attribute container type: {container_type:s} "
                    f"attribute: {name:s} data type: {data_type:s}"
                ) from exception

            column_definitions.append(f"{quoted_name:s} {storage_data_type:s}")

        quoted_table_name = self._QuoteIdentifier(container_type)
        column_definitions_string = ", ".join(column_definitions)
        query = f"CREATE TABLE {quoted_table_name:s} ({column_definitions_string:s});"

        try:
            self._cursor.execute(query)
        except (sqlite3.InterfaceError, sqlite3.OperationalError) as exception:
            raise OSError("Unable to query attribute container store") from exception

        self._existing_tables.add(container_type.lower())

    def _EnsureContainerTypeLoaded(self, container_type):
        """Ensures the sequence number for a container type is initialized.

        Args:
          container_type (str): attribute container type.
        """
        lookup_type = container_type.lower()
        if (
            lookup_type not in self._loaded_container_types
            and lookup_type not in self._attribute_container_sequence_numbers
        ):
            if self._is_open and self._cursor:
                next_sequence_number = self._GetNumberOfAttributeContainerRows(
                    container_type
                )
                self._SetAttributeContainerNextSequenceNumber(
                    container_type, next_sequence_number
                )
                self._loaded_container_types.add(lookup_type)

    def _Flush(self):
        """Ensures cached data is written to file.

        Raises:
          OSError: when there is an error querying the attribute container store.
        """
        for container_type, write_cache in self._write_cache.items():
            if len(write_cache) > 1:
                self._FlushWriteCache(container_type, write_cache, commit=False)

        self._write_cache = {}

        # We need to run commit or not all data is stored in the database.
        self._connection.commit()

    def _FlushWriteCache(self, container_type, write_cache, commit=True):
        """Flushes attribute container values cached for writing.

        Args:
          container_type (str): attribute container type.
          write_cache (list[tuple[str]]): cached attribute container values.
          commit (Optional[bool]): True if the transaction should be committed
              immediately after inserting the batch.

        Raises:
          OSError: when there is an error querying the attribute container store.
        """
        column_names = write_cache[0]
        rows = write_cache[1:]

        value_statement = ",".join(["?"] * len(column_names))
        value_statement = f"({value_statement:s})"
        values_statement = ", ".join([value_statement] * len(rows))

        quoted_table_name = self._QuoteIdentifier(container_type)
        quoted_column_names = [self._QuoteIdentifier(name) for name in column_names]
        column_names_string = ", ".join(quoted_column_names)

        query = (
            f"INSERT INTO {quoted_table_name:s} ({column_names_string:s}) "
            f"VALUES {values_statement:s}"
        )

        if self._storage_profiler:
            self._storage_profiler.StartTiming("write_new")

        try:
            values = list(itertools.chain(*rows))
            self._cursor.execute(query, values)
            if commit:
                self._connection.commit()

        except (sqlite3.InterfaceError, sqlite3.OperationalError) as exception:
            raise OSError("Unable to query attribute container store") from exception

        finally:
            if self._storage_profiler:
                self._storage_profiler.StopTiming("write_new")

        if self._storage_profiler:
            self._storage_profiler.Sample("write_new", "write", container_type, 0, 0)

    def _GetAttributeContainersWithFilter(
        self,
        container_type,
        column_names=None,
        filter_expression=None,
        filter_parameters=None,
        order_by=None,
    ):
        """Retrieves a specific type of stored attribute containers.

        Args:
          container_type (str): attribute container type.
          column_names (Optional[list[str]]): names of the columns to retrieve.
          filter_expression (Optional[str]): SQL expression to filter results by.
          filter_parameters (Optional[list[object]]): bound parameters for the
              filter expression.
          order_by (Optional[str]): name of a column to order the results by.

        Yields:
          AttributeContainer: attribute container.

        Raises:
          OSError: when there is an error querying the attribute container store.
        """
        self._CommitWriteCache(container_type)
        self._EnsureContainerTypeLoaded(container_type)

        if self._attribute_container_sequence_numbers[container_type.lower()]:
            default_column_names, default_column_types = self._GetCachedSchemaColumns(
                container_type
            )
            if column_names is None:
                column_names = default_column_names
                column_types = default_column_types
            else:
                schema = dict(default_column_types)
                column_types = [(name, schema[name]) for name in column_names]

            quoted_table_name = self._QuoteIdentifier(container_type)
            quoted_column_names = [self._QuoteIdentifier(name) for name in column_names]
            column_names_string = ", ".join(quoted_column_names)

            query = (
                f"SELECT _identifier, {column_names_string:s} "
                f"FROM {quoted_table_name:s}"
            )
            if filter_expression:
                query = " WHERE ".join([query, filter_expression])
            if order_by:
                quoted_order_by = self._QuoteIdentifier(order_by)
                query = " ORDER BY ".join([query, quoted_order_by])

            # Use a local cursor to prevent another query interrupting the generator.
            cursor = self._connection.cursor()

            try:
                try:
                    cursor.execute(query, filter_parameters or ())
                except (sqlite3.InterfaceError, sqlite3.OperationalError) as exception:
                    raise OSError(
                        f"Unable to query attribute container store for container: "
                        f"{container_type:s}"
                    ) from exception

                while True:
                    if self._storage_profiler:
                        self._storage_profiler.StartTiming("get_containers")

                    try:
                        row = cursor.fetchone()

                    finally:
                        if self._storage_profiler:
                            self._storage_profiler.StopTiming("get_containers")

                    if self._storage_profiler:
                        self._storage_profiler.Sample(
                            "get_containers", "read", container_type, 0, 0
                        )

                    if not row:
                        break

                    container = self._CreateAttributeContainerFromRow(
                        container_type,
                        column_names,
                        row,
                        1,
                        column_types=column_types,
                    )

                    identifier = containers_interface.AttributeContainerIdentifier(
                        name=container_type, sequence_number=row[0]
                    )
                    container.SetIdentifier(identifier)

                    yield container

            finally:
                try:
                    cursor.close()
                except sqlite3.ProgrammingError:
                    pass

    def _GetCachedSchemaColumns(self, container_type):
        """Retrieves cached sorted column names and types for a container type.

        Args:
          container_type (str): attribute container type.

        Returns:
          tuple[list[str], list[tuple[str, str]]]: sorted column names and
              column name/data type pairs.

        Raises:
          OSError: if the attribute container type is not supported.
        """
        lookup_type = container_type.lower()
        cached_schema = self._cached_schemas.get(lookup_type)
        if cached_schema is None:
            schema = self._GetAttributeContainerSchema(container_type)
            if not schema:
                raise OSError(
                    f"Unsupported attribute container type: {container_type:s}"
                )

            column_types = sorted(schema.items())
            column_names = [name for name, _ in column_types]
            cached_schema = (column_names, column_types)
            self._cached_schemas[lookup_type] = cached_schema

        return cached_schema

    def _GetExistingTableNames(self):
        """Retrieves the lower-case names of existing tables.

        Returns:
          set[str]: lower-case table names.

        Raises:
          OSError: when there is an error querying the attribute container store.
        """
        try:
            self._cursor.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
        except (sqlite3.InterfaceError, sqlite3.OperationalError) as exception:
            raise OSError("Unable to query attribute container store") from exception

        return {row[0].lower() for row in self._cursor.fetchall() if row and row[0]}

    def _GetExistingTableSequenceNumbers(self):
        """Retrieves sequence numbers of existing tables from sqlite_sequence.

        Returns:
          dict[str, int]: sequence numbers per lower-case table name.

        Raises:
          OSError: when there is an error querying the attribute container store.
        """
        try:
            self._cursor.execute("SELECT name, seq FROM sqlite_sequence")
        except (sqlite3.InterfaceError, sqlite3.OperationalError) as exception:
            raise OSError("Unable to query attribute container store") from exception

        return {
            row[0].lower(): row[1] or 0
            for row in self._cursor.fetchall()
            if row and row[0]
        }

    def _GetMappedIdentifier(self, identifier_string, counts_and_offsets):
        """Retrieves the new identifier of an attribute container that is copied.

        Args:
          identifier_string (str): identifier in the store that is copied from.
          counts_and_offsets (dict[str, tuple[int, int]]): number of attribute
              containers that are copied and the offset of their new sequence
              numbers, per lower-case attribute container type.

        Returns:
          str: identifier in this store.

        Raises:
          OSError: if the identifier does not refer to an attribute container that is
              copied.
        """
        match = None
        if isinstance(identifier_string, str):
            match = self._IDENTIFIER_STRING_RE.match(identifier_string)

        if match:
            name = match.group(1)
            sequence_number = int(match.group(2), 10)

            number_of_containers, offset = counts_and_offsets.get(name.lower(), (0, 0))
            if sequence_number <= number_of_containers:
                return f"{name:s}.{sequence_number + offset:d}"

        raise OSError(
            f"Unable to map identifier: {identifier_string!s} to a copied attribute "
            f"container"
        )

    def _GetMappedRows(
        self,
        source_cursor,
        container_type,
        offset,
        mapped_columns,
        counts_and_offsets,
    ):
        """Retrieves rows with the identifiers of this store.

        Args:
          source_cursor (sqlite3.Cursor): cursor with the rows to copy, where the first
              value is the sequence number.
          container_type (str): attribute container type.
          offset (int): offset of the new sequence numbers.
          mapped_columns (list[tuple[int, str]]): index and data type of the columns
              that can contain an identifier.
          counts_and_offsets (dict[str, tuple[int, int]]): number of attribute
              containers that are copied and the offset of their new sequence
              numbers, per lower-case attribute container type.

        Yields:
          list[object]: serialized values, where the first value is the sequence
              number.

        Raises:
          OSError: if a value cannot be mapped.
        """
        for row in source_cursor:
            values = list(row)
            values[0] += offset
            for column_index, data_type in mapped_columns:
                if values[column_index] is not None:
                    values[column_index] = self._GetMappedValue(
                        container_type,
                        data_type,
                        values[column_index],
                        counts_and_offsets,
                    )

            yield values

    def _GetMappedValue(self, container_type, data_type, value, counts_and_offsets):
        """Retrieves a serialized value with the identifiers of this store.

        This method is only called for values of the data type
        AttributeContainerIdentifier and of data types that the schema helper does not
        support. Values of other data types are assumed to not contain identifiers. A
        store that serializes attribute containers in another way needs to override this
        method to be able to copy them.

        Args:
          container_type (str): attribute container type.
          data_type (str): schema data type.
          value (object): serialized value in the store that is copied from.
          counts_and_offsets (dict[str, tuple[int, int]]): number of attribute
              containers that are copied and the offset of their new sequence
              numbers, per lower-case attribute container type.

        Returns:
          object: serialized value in this store.

        Raises:
          OSError: if the value cannot be mapped.
        """
        if data_type != "AttributeContainerIdentifier":
            raise OSError(
                f"Unable to copy attribute containers: {container_type:s} with "
                f"unsupported data type: {data_type:s}"
            )

        return self._GetMappedIdentifier(value, counts_and_offsets)

    def _GetMaximumRowIdentifier(self, container_type):
        """Retrieves the maximum row identifier of an existing table.

        Args:
          container_type (str): attribute container type.

        Returns:
          int: maximum row identifier or 0 if the table is empty.

        Raises:
          OSError: when there is an error querying the attribute container store.
        """
        # Note that this is SQLite specific, and will give inaccurate results if
        # there are DELETE commands run on the table. acstore does not run any
        # DELETE commands.
        quoted_table_name = self._QuoteIdentifier(container_type)
        query = f"SELECT MAX(_ROWID_) FROM {quoted_table_name:s} LIMIT 1"

        try:
            self._cursor.execute(query)
        except (sqlite3.InterfaceError, sqlite3.OperationalError) as exception:
            raise OSError("Unable to query attribute container store") from exception

        row = self._cursor.fetchone()
        if not row:
            return 0

        return row[0] or 0

    def _GetNumberOfAttributeContainerRows(self, container_type):
        """Retrieves the number of attribute container rows.

        Args:
          container_type (str): attribute container type.

        Returns:
          int: the number of rows of a specified attribute container type.

        Raises:
          OSError: when there is an error querying the attribute container store.
        """
        self._CommitWriteCache(container_type)

        if not self._HasTable(container_type):
            return 0

        return self._GetMaximumRowIdentifier(container_type)

    def _GetRowFromWriteCache(self, container_type, index):
        """Retrieves the values of an attribute container that was not yet stored.

        Args:
          container_type (str): attribute container type.
          index (int): attribute container index.

        Returns:
          list[object]: serialized values for each of the columns or None if
              the attribute container is not in the write cache.
        """
        lookup_type = container_type.lower()
        # Note that the first item in the write cache contains the column names.
        write_cache = self._write_cache.get(lookup_type)
        if not write_cache:
            return None

        number_of_rows = len(write_cache) - 1
        number_of_containers = self._attribute_container_sequence_numbers[lookup_type]
        row_index = index - (number_of_containers - number_of_rows)
        if 0 <= row_index < number_of_rows:
            return write_cache[row_index + 1]

        return None

    @classmethod
    def _GetSQLiteURI(cls, path, read_only=False):
        """Builds a SQLite file URI for a path.

        Args:
          path (str): absolute path to the SQLite file.
          read_only (Optional[bool]): True if the URI should request read-only
              mode.

        Returns:
          str: SQLite file URI or None if the path cannot be represented as a
              URI.
        """
        try:
            path_uri = pathlib.Path(path).as_uri()
        except ValueError:
            return None

        if read_only:
            path_uri = f"{path_uri:s}?mode=ro"

        return path_uri

    def _GetTableColumns(self, cursor, table_name):
        """Retrieves the columns of a table.

        Args:
          cursor (sqlite3.Cursor): cursor of the store that contains the table.
          table_name (str): name of the table.

        Returns:
          dict[str, str]: SQLite data type per column name.
        """
        quoted_table_name = self._QuoteIdentifier(table_name)
        cursor.execute(f"PRAGMA table_info({quoted_table_name:s})")
        return {row[1]: row[2] for row in cursor.fetchall()}

    def _HasTable(self, table_name):
        """Determines if a specific table exists.

        Args:
          table_name (str): name of the table.

        Returns:
          bool: True if the table exists, False otherwise.

        Raises:
          OSError: when there is an error querying the attribute container store.
        """
        try:
            self._cursor.execute(self._HAS_TABLE_QUERY, (table_name,))
        except (sqlite3.InterfaceError, sqlite3.OperationalError) as exception:
            raise OSError("Unable to query attribute container store") from exception

        return bool(self._cursor.fetchone())

    def _PrepareCopy(self, container_type):
        """Prepares the store to copy a specific type of attribute containers from.

        Args:
          container_type (str): attribute container type.

        Returns:
          int: number of attribute containers to copy.

        Raises:
          OSError: when there is an error querying the attribute container store or
              if the sequence numbers do not match the rows.
        """
        self._CommitWriteCache(container_type)

        number_of_rows, first_row, last_row = 0, None, None
        if self._HasTable(container_type):
            quoted_table_name = self._QuoteIdentifier(container_type)
            self._cursor.execute(
                f"SELECT COUNT(*), MIN(_identifier), MAX(_identifier) "
                f"FROM {quoted_table_name:s}"
            )
            number_of_rows, first_row, last_row = self._cursor.fetchone()

        if number_of_rows != self.GetNumberOfAttributeContainers(container_type) or (
            number_of_rows and (first_row, last_row) != (1, number_of_rows)
        ):
            raise OSError(
                f"Unable to copy attribute containers: {container_type:s} with "
                f"missing rows"
            )

        return number_of_rows

    @classmethod
    def _QuoteIdentifier(cls, identifier):
        """Validates and quotes a SQLite identifier.

        Args:
          identifier (str): table or column identifier.

        Returns:
          str: backtick-quoted SQLite identifier.

        Raises:
          OSError: if the identifier is not a valid SQL identifier.
        """
        if not isinstance(identifier, str) or not cls._IDENTIFIER_RE.match(identifier):
            raise OSError(f"Invalid SQL identifier: {identifier!s}")

        return f"`{identifier:s}`"

    def _RaiseIfNotReadable(self):
        """Raises if the attribute container store is not readable.

        Raises:
          OSError: when the attribute container store is closed.
        """
        if not self._is_open:
            raise OSError("Unable to read from closed attribute container store.")

    def _RaiseIfNotWritable(self):
        """Raises if the attribute container store is not writable.

        Raises:
          OSError: when the attribute container store is closed or read-only.
        """
        if not self._is_open:
            raise OSError("Unable to write to closed attribute container store.")

        if self._read_only:
            raise OSError("Unable to write to read-only attribute container store.")

    def _ReadAndCheckStorageMetadata(self, check_readable_only=False):
        """Reads storage metadata and checks that the values are valid.

        Args:
          check_readable_only (Optional[bool]): whether the store should only be
              checked to see if it can be read. If False, the store will be checked
              to see if it can be read and written to.

        Raises:
          OSError: when there is an error querying the attribute container store.
        """
        metadata_values = self._ReadMetadata()

        self._CheckStorageMetadata(
            metadata_values, check_readable_only=check_readable_only
        )

        self.format_version = metadata_values["format_version"]
        self.serialization_format = metadata_values["serialization_format"]

    def _ReadMetadata(self):
        """Reads metadata.

        Returns:
          dict[str, str]: metadata values.

        Raises:
          OSError: when there is an error querying the attribute container store.
        """
        query = "SELECT key, value FROM metadata"

        try:
            self._cursor.execute(query)
        except (sqlite3.InterfaceError, sqlite3.OperationalError) as exception:
            raise OSError("Unable to query attribute container store") from exception

        return {row[0]: row[1] for row in self._cursor.fetchall()}

    def _ReadRow(self, container_type, row_number):
        """Reads the values of an attribute container from the database.

        Args:
          container_type (str): attribute container type.
          row_number (int): number of the row.

        Returns:
          tuple[object, ...]: values for each of the columns or None if not
              available.

        Raises:
          OSError: when there is an error querying the attribute container store
              or if an unsupported attribute container is provided.
        """
        lookup_type = container_type.lower()
        query = self._cached_select_row_queries.get(lookup_type)
        if query is None:
            column_names, _ = self._GetCachedSchemaColumns(container_type)

            quoted_table_name = self._QuoteIdentifier(container_type)
            quoted_column_names = [self._QuoteIdentifier(name) for name in column_names]
            column_names_string = ", ".join(quoted_column_names)

            query = (
                f"SELECT {column_names_string:s} FROM {quoted_table_name:s} "
                "WHERE rowid = ?"
            )
            self._cached_select_row_queries[lookup_type] = query

        try:
            self._cursor.execute(query, (row_number,))
        except (sqlite3.InterfaceError, sqlite3.OperationalError) as exception:
            raise OSError("Unable to query attribute container store") from exception

        if self._storage_profiler:
            self._storage_profiler.StartTiming("get_container_by_index")

        try:
            row = self._cursor.fetchone()

        finally:
            if self._storage_profiler:
                self._storage_profiler.StopTiming("get_container_by_index")

        if self._storage_profiler:
            self._storage_profiler.Sample(
                "get_container_by_index", "read", container_type, 0, 0
            )

        return row

    def _SerializeAttributeContainerValues(self, container, column_types):
        """Serializes the attribute values of a container for storage.

        Args:
          container (AttributeContainer): attribute container.
          column_types (list[tuple[str, str]]): column name and data type pairs.

        Returns:
          list[object]: serialized values for each of the columns.

        Raises:
          OSError: if an attribute data type is not supported.
        """
        identifier_class = containers_interface.AttributeContainerIdentifier
        passthrough_types = self._PASSTHROUGH_DATA_TYPES
        row_values = []

        for name, data_type in column_types:
            attribute_value = getattr(container, name, None)
            if data_type in passthrough_types:
                row_values.append(attribute_value)
            elif data_type == "bool":
                row_values.append(
                    None if attribute_value is None else int(attribute_value)
                )
            elif data_type == "AttributeContainerIdentifier":
                if isinstance(attribute_value, identifier_class):
                    row_values.append(attribute_value.CopyToString())
                else:
                    row_values.append(attribute_value)
            else:
                try:
                    row_value = self._schema_helper.SerializeValue(
                        data_type, attribute_value
                    )
                except OSError as exception:
                    raise OSError(
                        f"Unsupported attribute container type: "
                        f"{container.CONTAINER_TYPE:s} attribute: {name:s} "
                        f"data type: {data_type:s}"
                    ) from exception

                row_values.append(row_value)

        return row_values

    def _UpdateStorageMetadataFormatVersion(self):
        """Updates the storage metadata format version.

        Raises:
          OSError: when there is an error querying the attribute container store.
        """
        if self.format_version >= self._UPGRADE_COMPATIBLE_FORMAT_VERSION:
            query = "UPDATE metadata SET value = ? WHERE key = 'format_version'"
            format_version_string = f"{self._FORMAT_VERSION:d}"

            try:
                self._cursor.execute(query, (format_version_string,))
            except (sqlite3.InterfaceError, sqlite3.OperationalError) as exception:
                raise OSError(
                    "Unable to query attribute container store"
                ) from exception

            self.format_version = self._FORMAT_VERSION

    def _WriteExistingAttributeContainer(self, container):
        """Writes an existing attribute container to the store.

        The table for the container type must exist.

        Args:
          container (AttributeContainer): attribute container.

        Raises:
          OSError: when there is an error querying the attribute container store
              or if an unsupported attribute container is provided.
        """
        self._CommitWriteCache(container.CONTAINER_TYPE)

        identifier = container.GetIdentifier()
        if (
            not identifier
            or not identifier.name
            or identifier.name.lower() != container.CONTAINER_TYPE.lower()
            or identifier.sequence_number is None
        ):
            raise OSError(
                f"Missing attribute container: {container.CONTAINER_TYPE:s} with "
                f"identifier: {identifier!s}"
            )

        column_names, column_types = self._GetCachedSchemaColumns(
            container.CONTAINER_TYPE
        )
        row_values = self._SerializeAttributeContainerValues(container, column_types)
        row_values.append(identifier.sequence_number)

        lookup_type = container.CONTAINER_TYPE.lower()
        query = self._cached_update_queries.get(lookup_type)
        if query is None:
            quoted_table_name = self._QuoteIdentifier(container.CONTAINER_TYPE)
            column_assignments = [
                f"{self._QuoteIdentifier(name):s} = ?" for name in column_names
            ]
            column_assignments_string = ", ".join(column_assignments)
            query = (
                f"UPDATE {quoted_table_name:s} SET {column_assignments_string:s} "
                "WHERE _identifier = ?"
            )
            self._cached_update_queries[lookup_type] = query

        if self._storage_profiler:
            self._storage_profiler.StartTiming("write_existing")

        try:
            self._cursor.execute(query, row_values)
            self._connection.commit()
        except (sqlite3.InterfaceError, sqlite3.OperationalError) as exception:
            raise OSError("Unable to query attribute container store") from exception

        finally:
            if self._storage_profiler:
                self._storage_profiler.StopTiming("write_existing")

        if self._storage_profiler:
            self._storage_profiler.Sample(
                "write_existing", "write", container.CONTAINER_TYPE, 0, 0
            )

        if self._cursor.rowcount == 0:
            identifier_string = identifier.CopyToString()
            raise OSError(
                f"Missing attribute container: {container.CONTAINER_TYPE:s} with "
                f"identifier: {identifier_string!s}"
            )

        self._CacheAttributeContainerByIndex(container, identifier.sequence_number - 1)

    def _WriteMetadata(self):
        """Writes metadata.

        Raises:
          OSError: when there is an error querying the attribute container store.
        """
        try:
            self._cursor.execute(self._CREATE_METADATA_TABLE_QUERY)
        except (sqlite3.InterfaceError, sqlite3.OperationalError) as exception:
            raise OSError("Unable to query attribute container store") from exception

        self._WriteMetadataValue("format_version", f"{self._FORMAT_VERSION:d}")
        self._WriteMetadataValue("serialization_format", self.serialization_format)

    def _WriteMetadataValue(self, key, value):
        """Writes a metadata value.

        Args:
          key (str): key of the storage metadata.
          value (str): value of the storage metadata.

        Raises:
          OSError: when there is an error querying the attribute container store.
        """
        try:
            self._cursor.execute(self._INSERT_METADATA_VALUE_QUERY, (key, value))
        except (sqlite3.InterfaceError, sqlite3.OperationalError) as exception:
            raise OSError("Unable to query attribute container store") from exception

    def _WriteNewAttributeContainer(self, container):
        """Writes a new attribute container to the store.

        The table for the container type is created if needed.

        Args:
          container (AttributeContainer): attribute container.

        Raises:
          OSError: when there is an error querying the attribute container store
              or if an unsupported attribute container is provided.
        """
        column_names, column_types = self._GetCachedSchemaColumns(
            container.CONTAINER_TYPE
        )
        row_values = self._SerializeAttributeContainerValues(container, column_types)

        self._EnsureContainerTypeLoaded(container.CONTAINER_TYPE)

        lookup_type = container.CONTAINER_TYPE.lower()
        current_sequence_number = self._attribute_container_sequence_numbers[
            lookup_type
        ]
        if current_sequence_number == 0 and lookup_type not in self._existing_tables:
            self._CreateAttributeContainerTable(container.CONTAINER_TYPE)

        self._CacheAttributeContainerForWrite(
            container.CONTAINER_TYPE, column_names, row_values
        )

        next_sequence_number = self._GetAttributeContainerNextSequenceNumber(
            container.CONTAINER_TYPE
        )

        identifier = containers_interface.AttributeContainerIdentifier(
            name=container.CONTAINER_TYPE, sequence_number=next_sequence_number
        )
        # Note that the container is not added to the read cache, since that requires a
        # copy and most containers are not read by the store that wrote them.
        container.SetIdentifier(identifier)

    @classmethod
    def CheckSupportedFormat(cls, path):
        """Checks if the attribute container store format is supported.

        Args:
          path (str): path to the attribute container store.

        Returns:
          bool: True if the format is supported.
        """
        # Check if the path is an existing file, to prevent sqlite3 creating
        # an empty database file.
        if not os.path.isfile(path):
            return False

        result = False
        connection = None

        try:
            absolute_path = os.path.abspath(path)
            path_uri = cls._GetSQLiteURI(absolute_path, read_only=True)

            if path_uri:
                connection = sqlite3.connect(path_uri, uri=True)
            else:
                connection = sqlite3.connect(absolute_path)

            cursor = connection.cursor()

            query = "SELECT key, value FROM metadata"
            cursor.execute(query)

            metadata_values = {row[0]: row[1] for row in cursor.fetchall()}

            cls._CheckStorageMetadata(metadata_values, check_readable_only=True)
            result = True

        except (OSError, TypeError, ValueError, sqlite3.DatabaseError):
            pass

        finally:
            if connection:
                connection.close()

        return result

    def Close(self):
        """Closes the file.

        Raises:
          OSError: if the attribute container store is already closed.
        """
        if not self._is_open:
            raise OSError("Attribute container store already closed.")

        try:
            if self._connection:
                self._Flush()
                if not self._read_only and self._is_wal_mode:
                    try:
                        # Checkpoint the WAL and switch back to DELETE mode so
                        # the closed store is a single self-contained file that
                        # can be opened read-only even on read-only media.
                        self._connection.execute("PRAGMA journal_mode=DELETE")
                    except sqlite3.OperationalError:
                        pass

        finally:
            if self._connection:
                self._connection.close()
                self._connection = None
                self._cursor = None

            self._cached_schemas.clear()
            self._cached_select_row_queries.clear()
            self._cached_update_queries.clear()
            self._existing_tables.clear()
            self._loaded_container_types.clear()
            self._write_cache = {}
            self._attribute_container_cache.clear()
            self._attribute_container_sequence_numbers.clear()
            self._copy_cached_containers = True
            self._is_open = False
            self._is_wal_mode = False

    def CopyAttributeContainers(self, source_store, container_types):
        """Copies all attribute containers of specific types from another store.

        The attribute containers are copied without deserializing them. They are added
        after the existing attribute containers, in the same order, and values of the
        data type AttributeContainerIdentifier are replaced. Therefore the types of
        attribute containers that are referred to must be copied by the same call.

        Identifiers inside values of other data types that are registered with the
        schema helper are copied unchanged. Attribute containers with such values must
        not be copied with this method.

        Either all or none of the attribute containers are copied. If an error is raised
        this store contains the same attribute containers as before the call.

        Args:
          source_store (SQLiteAttributeContainerStore): store to copy from.
          container_types (list[str]): attribute container types, in any order.

        Raises:
          OSError: when a store is closed or cannot be queried, if this store is
              read-only, if the format or schema of the stores differ, if an attribute
              container refers to one that is not copied or if a value cannot be mapped.
        """
        self._RaiseIfNotWritable()

        if source_store is self or not isinstance(
            source_store, SQLiteAttributeContainerStore
        ):
            raise OSError("Unsupported attribute container store to copy from.")

        # The source store is of the same class.
        # pylint: disable=protected-access
        source_store._RaiseIfNotReadable()

        if source_store._ReadMetadata() != self._ReadMetadata():
            raise OSError("Unable to copy from store with different format.")

        # Prevent copying attribute containers of the same type more than once.
        container_types = {name.lower(): name for name in container_types}

        existing_tables = set(self._existing_tables)
        is_committed = False

        if self._storage_profiler:
            self._storage_profiler.StartTiming("copy_containers")

        try:
            counts_and_offsets = {}
            for lookup_type, container_type in container_types.items():
                self._GetCachedSchemaColumns(container_type)
                self._CommitWriteCache(container_type)
                self._EnsureContainerTypeLoaded(container_type)

                counts_and_offsets[lookup_type] = (
                    source_store._PrepareCopy(container_type),
                    self._attribute_container_sequence_numbers[lookup_type],
                )

            # Creating a table does not start a transaction.
            self._connection.commit()
            self._cursor.execute("BEGIN IMMEDIATE")

            with contextlib.closing(source_store._connection.cursor()) as source_cursor:
                for lookup_type, container_type in container_types.items():
                    if counts_and_offsets[lookup_type][0]:
                        self._CopyAttributeContainerRows(
                            source_cursor, container_type, counts_and_offsets
                        )

            self._connection.commit()
            is_committed = True

        except sqlite3.Error as exception:
            raise OSError("Unable to copy attribute containers") from exception

        finally:
            if not is_committed:
                self._connection.rollback()
                self._existing_tables = existing_tables

            if self._storage_profiler:
                self._storage_profiler.StopTiming("copy_containers")

        for lookup_type, (number_of_rows, offset) in counts_and_offsets.items():
            self._SetAttributeContainerNextSequenceNumber(
                lookup_type, offset + number_of_rows
            )
            if self._storage_profiler:
                self._storage_profiler.Sample(
                    "copy_containers", "write", container_types[lookup_type], 0, 0
                )

    def GetAttributeContainerByIdentifier(self, container_type, identifier):
        """Retrieves a specific type of container with a specific identifier.

        Args:
          container_type (str): container type.
          identifier (AttributeContainerIdentifier): attribute container identifier.

        Returns:
          AttributeContainer: attribute container or None if not available.

        Raises:
          OSError: when the store is closed or if an unsupported attribute
              container is provided.
        """
        self._RaiseIfNotReadable()

        if (
            not identifier
            or not identifier.name
            or identifier.name.lower() != container_type.lower()
            or identifier.sequence_number is None
        ):
            return None

        return self.GetAttributeContainerByIndex(
            container_type, identifier.sequence_number - 1
        )

    def GetAttributeContainerByIndex(self, container_type, index):
        """Retrieves a specific attribute container.

        Args:
          container_type (str): attribute container type.
          index (int): attribute container index.

        Returns:
          AttributeContainer: attribute container or None if not available.

        Raises:
          OSError: when there is an error querying the attribute container store
              or if an unsupported attribute container is provided.
        """
        self._RaiseIfNotReadable()

        container = self._GetCachedAttributeContainer(container_type, index)
        if container:
            return container

        self._EnsureContainerTypeLoaded(container_type)

        if not self._attribute_container_sequence_numbers[container_type.lower()]:
            return None

        # Note that the write cache is not committed, since a commit for every attribute
        # container that is read after it was written has a significant impact on the
        # performance.
        row = self._GetRowFromWriteCache(container_type, index)
        if row is None:
            row = self._ReadRow(container_type, index + 1)
        if row is None:
            return None

        column_names, column_types = self._GetCachedSchemaColumns(container_type)
        container = self._CreateAttributeContainerFromRow(
            container_type, column_names, row, 0, column_types=column_types
        )

        identifier = containers_interface.AttributeContainerIdentifier(
            name=container_type, sequence_number=index + 1
        )
        container.SetIdentifier(identifier)

        self._CacheAttributeContainerByIndex(container, index)
        return container

    def GetAttributeContainers(self, container_type, filter_expression=None):
        """Retrieves a specific type of stored attribute containers.

        Args:
          container_type (str): attribute container type.
          filter_expression (Optional[str]): expression to filter the resulting
              attribute containers by.

        Returns:
          generator(AttributeContainer): attribute container generator.

        Raises:
          OSError: when there is an error querying the attribute container store
              or if an unsupported attribute container is provided.
          TypeError: if the filter expression is not supported.
        """
        self._RaiseIfNotReadable()

        column_names, _ = self._GetCachedSchemaColumns(container_type)

        sql_filter_expression = None
        filter_parameters = None
        if filter_expression:
            expression_ast = ast.parse(filter_expression, mode="eval")
            if not isinstance(expression_ast.body, (ast.BoolOp, ast.Compare)):
                raise TypeError(expression_ast.body)

            filter_parameters = []
            sql_filter_expression = self._ast_to_sql_helper.ConvertNode(
                expression_ast.body, parameters=filter_parameters
            )

        return self._GetAttributeContainersWithFilter(
            container_type,
            column_names=column_names,
            filter_expression=sql_filter_expression,
            filter_parameters=filter_parameters,
        )

    def GetNumberOfAttributeContainers(self, container_type):
        """Retrieves the number of a specific type of attribute containers.

        Args:
          container_type (str): attribute container type.

        Returns:
          int: the number of containers of a specified type.
        """
        self._EnsureContainerTypeLoaded(container_type)
        return self._attribute_container_sequence_numbers[container_type.lower()]

    def HasAttributeContainers(self, container_type):
        """Determines if store contains a specific type of attribute containers.

        Args:
          container_type (str): attribute container type.

        Returns:
          bool: True if the store contains the specified type of attribute
              containers.
        """
        self._EnsureContainerTypeLoaded(container_type)
        return self._attribute_container_sequence_numbers[container_type.lower()] > 0

    def Open(self, path=None, read_only=True, **unused_kwargs):
        """Opens the store.

        Args:
          path (Optional[str]): path to the attribute container store.
          read_only (Optional[bool]): True if the file should be opened in
              read-only mode.

        Raises:
          OSError: if the attribute container store is already opened or if
              the database cannot be connected.
          ValueError: if path is missing.
        """
        if self._is_open:
            raise OSError("Attribute container store already opened.")

        if not path:
            raise ValueError("Missing path.")

        path = os.path.abspath(path)
        path_uri = self._GetSQLiteURI(path, read_only=read_only)

        try:
            if path_uri:
                connection = sqlite3.connect(
                    path_uri,
                    isolation_level="DEFERRED",
                    uri=True,
                )
            else:
                connection = sqlite3.connect(path, isolation_level="DEFERRED")
        except sqlite3.Error as exception:
            raise OSError(
                f"Unable to open attribute container store with error: {exception!s}"
            ) from exception

        try:
            if not read_only:
                # Use WAL journal mode with synchronous=NORMAL so writes remain
                # crash-safe without forcing an fsync on every commit.
                try:
                    journal_cursor = connection.execute("PRAGMA journal_mode=WAL")
                    journal_row = journal_cursor.fetchone()
                    if journal_row and str(journal_row[0]).lower() == "wal":
                        self._is_wal_mode = True
                except (sqlite3.InterfaceError, sqlite3.OperationalError):
                    pass

                try:
                    connection.execute("PRAGMA synchronous=NORMAL")

                except (sqlite3.InterfaceError, sqlite3.OperationalError) as exception:
                    raise OSError(
                        "Unable to query attribute container store"
                    ) from exception

            self._connection = connection
            self._cursor = connection.cursor()
            self._read_only = read_only

            # Copying cached attribute containers has a significant impact on the
            # performance and changes cannot be written to a read-only store.
            self._copy_cached_containers = not read_only

            is_new_store = False
            if read_only:
                self._ReadAndCheckStorageMetadata(check_readable_only=True)
                existing_tables = self._GetExistingTableNames()
            else:
                existing_tables = self._GetExistingTableNames()
                if "metadata" not in existing_tables:
                    self._WriteMetadata()
                    existing_tables.add("metadata")
                    is_new_store = True
                else:
                    self._ReadAndCheckStorageMetadata()

                    # Update the storage metadata format version in case we are adding
                    # new format features that are not backwards compatible.
                    self._UpdateStorageMetadataFormatVersion()

                self._connection.commit()

            self._existing_tables = existing_tables

            if not is_new_store and "sqlite_sequence" in existing_tables:
                table_sequence_numbers = self._GetExistingTableSequenceNumbers()
            else:
                table_sequence_numbers = {}

            # Initialize next_sequence_number based on the file contents so that
            # AttributeContainerIdentifier points to the correct attribute container.
            for container_type in self._containers_manager.GetContainerTypes():
                lookup_type = container_type.lower()
                if lookup_type in table_sequence_numbers:
                    next_sequence_number = table_sequence_numbers[lookup_type]
                elif lookup_type in existing_tables:
                    next_sequence_number = self._GetMaximumRowIdentifier(container_type)
                else:
                    next_sequence_number = 0

                self._SetAttributeContainerNextSequenceNumber(
                    container_type, next_sequence_number
                )
                self._loaded_container_types.add(lookup_type)

            self._is_open = True

        finally:
            if not self._is_open:
                connection.close()
                self._connection = None
                self._cursor = None
                self._copy_cached_containers = True
                self._existing_tables.clear()
                self._is_wal_mode = False
                self._loaded_container_types.clear()
                self._read_only = True
