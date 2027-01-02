#!/usr/bin/env python3
"""Tests for the SQLite-based attribute container store."""

import ast
import gc
import gzip
import json
import os
import sqlite3
import stat
import tempfile
import tracemalloc
import unittest
from unittest import mock

from acstore import interface
from acstore import profilers
from acstore import sqlite_store
from acstore.containers import interface as containers_interface
from acstore.containers import manager as containers_manager
from acstore.helpers import schema as schema_helper

from tests import test_lib


class _TestListJSONAttributeSerializer(interface.AttributeSerializer):
    """JSON attribute serializer for list/set values for testing purposes."""

    def DeserializeValue(self, value):
        """Deserializes a value.

        Args:
          value (list[str]): serialized value.

        Returns:
          list[str]: runtime value.
        """
        return value

    def SerializeValue(self, value):
        """Serializes a value.

        Args:
          value (list[str]): runtime value.

        Returns:
          list[str]: serialized value.
        """
        return value


class _TestSetJSONAttributeSerializer(interface.AttributeSerializer):
    """JSON attribute serializer that returns a set for testing purposes."""

    def DeserializeValue(self, value):
        """Deserializes a value.

        Args:
          value (list[str]): serialized value.

        Returns:
          set[str]: runtime value.
        """
        return set(value)

    def SerializeValue(self, value):
        """Serializes a value.

        Args:
          value (list[str]): runtime value.

        Returns:
          set[str]: serialized value.
        """
        return set(value)


class _TestUnregisteredContainer(containers_interface.AttributeContainer):
    """Unregistered attribute container for testing error paths."""

    CONTAINER_TYPE = "unregistered_container"


class _TestMultiColumnContainer(containers_interface.AttributeContainer):
    """Attribute container with multiple columns for filter precedence tests."""

    CONTAINER_TYPE = "test_multi"

    SCHEMA = {"first": "int", "second": "int", "third": "int"}

    def __init__(self, first=None, second=None, third=None):
        """Initializes a test attribute container.

        Args:
          first (Optional[int]): first value.
          second (Optional[int]): second value.
          third (Optional[int]): third value.
        """
        super().__init__()
        self.first = first
        self.second = second
        self.third = third


class _TestMixedCaseSQLiteContainer(containers_interface.AttributeContainer):
    """Attribute container with a mixed-case type name for SQLite tests."""

    CONTAINER_TYPE = "TestMixedCaseSQLite"

    SCHEMA = {"attribute": "str"}

    def __init__(self, attribute=None):
        """Initializes a test attribute container.

        Args:
          attribute (Optional[str]): attribute value.
        """
        super().__init__()
        self.attribute = attribute


class _TestReservedKeywordContainer(containers_interface.AttributeContainer):
    """Attribute container with a SQL reserved keyword column for testing."""

    CONTAINER_TYPE = "test_reserved_keyword"

    SCHEMA = {"group": "str"}

    def __init__(self, group=None):
        """Initializes a test attribute container.

        Args:
          group (Optional[str]): group value.
        """
        super().__init__()
        self.group = group


class _TestAllTypesContainer(containers_interface.AttributeContainer):
    """Attribute container exercising all built-in and custom schema types."""

    CONTAINER_TYPE = "test_all_types"

    SCHEMA = {
        "flag": "bool",
        "count": "int",
        "label": "str",
        "pair": "test.Pair",
        "parent_identifier": "AttributeContainerIdentifier",
        "timestamp": "timestamp",
    }

    def __init__(
        self,
        flag=None,
        count=None,
        label=None,
        pair=None,
        parent_identifier=None,
        timestamp=None,
    ):
        """Initializes a test attribute container.

        Args:
          flag (Optional[bool]): boolean value.
          count (Optional[int]): integer value.
          label (Optional[str]): string value.
          pair (Optional[tuple[str, str]]): custom pair value.
          parent_identifier (Optional[AttributeContainerIdentifier]): identifier.
          timestamp (Optional[int]): timestamp value.
        """
        super().__init__()
        self.flag = flag
        self.count = count
        self.label = label
        self.pair = pair
        self.parent_identifier = parent_identifier
        self.timestamp = timestamp


class _TestUnsupportedTypeContainer(containers_interface.AttributeContainer):
    """Attribute container with an unsupported schema type for testing."""

    CONTAINER_TYPE = "test_unsupported"

    SCHEMA = {"bad_attribute": "unsupported.Type"}

    def __init__(self):
        """Initializes a test attribute container."""
        super().__init__()
        self.bad_attribute = "value"


class _TestReferenceContainer(containers_interface.AttributeContainer):
    """Attribute container that refers to another one for testing copying."""

    CONTAINER_TYPE = "test_reference"

    SCHEMA = {"attribute": "str", "parent_identifier": "AttributeContainerIdentifier"}

    def __init__(self, attribute=None, parent_identifier=None):
        """Initializes a test attribute container.

        Args:
          attribute (Optional[str]): attribute value.
          parent_identifier (Optional[AttributeContainerIdentifier]): identifier.
        """
        super().__init__()
        self.attribute = attribute
        self.parent_identifier = parent_identifier


class _TestSQLiteAttributeContainerStoreLosesRow(
    sqlite_store.SQLiteAttributeContainerStore
):
    """Test class that loses a row when attribute containers are copied."""

    def _GetMappedRows(self, *arguments):
        """Retrieves rows with the identifiers of this store.

        Args:
          arguments (tuple[object, ...]): arguments of the overridden method.

        Yields:
          list[object]: serialized values, except for those of the first row.
        """
        generator = super()._GetMappedRows(*arguments)
        next(generator, None)
        yield from generator


class _TestSQLiteAttributeContainerStoreMapsValues(
    sqlite_store.SQLiteAttributeContainerStore
):
    """Test class that maps identifiers in values of an unsupported data type."""

    def _GetMappedValue(self, container_type, data_type, value, counts_and_offsets):
        """Retrieves a serialized value with the identifiers of this store.

        Args:
          container_type (str): attribute container type.
          data_type (str): schema data type.
          value (object): serialized value in the store that is copied from.
          counts_and_offsets (dict[str, tuple[int, int]]): number and offset of
              the attribute containers that are copied.

        Returns:
          object: serialized value in this store.
        """
        if data_type == "unsupported.Type":
            identifier = self._GetMappedIdentifier(value[1:-1], counts_and_offsets)
            return f"<{identifier:s}>"

        return super()._GetMappedValue(
            container_type, data_type, value, counts_and_offsets
        )


class _TestSQLiteAttributeContainerStoreV20220716(
    sqlite_store.SQLiteAttributeContainerStore
):
    """Test class for testing format compatibility checks."""

    _FORMAT_VERSION = 20220716
    _APPEND_COMPATIBLE_FORMAT_VERSION = 20211121
    _UPGRADE_COMPATIBLE_FORMAT_VERSION = 20211121
    _READ_COMPATIBLE_FORMAT_VERSION = 20211121


class _TestSQLiteAttributeContainerStoreV20221023(
    sqlite_store.SQLiteAttributeContainerStore
):
    """Test class for testing format compatibility checks."""

    _FORMAT_VERSION = 20221023
    _APPEND_COMPATIBLE_FORMAT_VERSION = 20221023
    _UPGRADE_COMPATIBLE_FORMAT_VERSION = 20221023
    _READ_COMPATIBLE_FORMAT_VERSION = 20211121


class _TestSQLiteAttributeContainerStoreUpgrade(
    sqlite_store.SQLiteAttributeContainerStore
):
    """Test class for testing format upgrade checks."""

    _FORMAT_VERSION = 20230312
    _APPEND_COMPATIBLE_FORMAT_VERSION = 20220716
    _UPGRADE_COMPATIBLE_FORMAT_VERSION = 20220716
    _READ_COMPATIBLE_FORMAT_VERSION = 20211121


class _TestReferenceAttributeContainer(containers_interface.AttributeContainer):
    """Attribute container with a reference for testing purposes.

    Attributes:
      reference (AttributeContainerIdentifier): identifier of a test container.
    """

    CONTAINER_TYPE = "test_reference"

    SCHEMA = {"reference": "test.Reference"}

    def __init__(self):
        """Initializes an attribute container."""
        super().__init__()
        self.reference = None


class _TestJSONReferenceAttributeSerializer(interface.AttributeSerializer):
    """JSON reference attribute serializer for testing purposes."""

    def DeserializeValue(self, value):
        """Deserializes a value.

        Args:
          value (str): serialized value.

        Returns:
          AttributeContainerIdentifier: runtime value.
        """
        identifier = containers_interface.AttributeContainerIdentifier()
        identifier.CopyFromString(value)
        return identifier

    def SerializeValue(self, value):
        """Serializes a value.

        Args:
          value (AttributeContainerIdentifier): runtime value.

        Returns:
          str: serialized value.
        """
        return value.CopyToString()


class _TestSQLiteReferenceAttributeSerializer(sqlite_store.SQLiteAttributeSerializer):
    """SQLite reference attribute serializer for testing purposes."""

    STORAGE_DATA_TYPE = "INTEGER"

    def DeserializeValue(self, value):
        """Deserializes a value.

        Args:
          value (int|str): serialized value, where a string is either JSON
              or an integer that was stored in a TEXT column.

        Returns:
          AttributeContainerIdentifier: runtime value.
        """
        if isinstance(value, str) and value.startswith('"'):
            identifier = containers_interface.AttributeContainerIdentifier()
            identifier.CopyFromString(json.loads(value))
            return identifier

        return containers_interface.AttributeContainerIdentifier(
            name="test_container", sequence_number=int(value)
        )

    def SerializeValue(self, value):
        """Serializes a value.

        Args:
          value (AttributeContainerIdentifier): runtime value.

        Returns:
          int: serialized value.
        """
        return value.sequence_number


class _TestSQLiteTimestampReferenceAttributeSerializer(
    _TestSQLiteReferenceAttributeSerializer
):
    """SQLite reference attribute serializer that uses a TIMESTAMP column."""

    STORAGE_DATA_TYPE = "TIMESTAMP"


class _TestSQLiteUntypedReferenceAttributeSerializer(
    _TestSQLiteReferenceAttributeSerializer
):
    """SQLite reference attribute serializer without a storage data type."""

    STORAGE_DATA_TYPE = None


class PythonAST2SQLHelperTest(test_lib.BaseTestCase):
    """Tests for the Python AST to SQL helper."""

    def testConvertNode(self):
        """Tests the ConvertNode function."""
        ast_to_sql_helper = sqlite_store.PythonAST2SQLHelper()

        expression_ast = ast.parse("attribute == -5", mode="eval")
        sql_expression = ast_to_sql_helper.ConvertNode(expression_ast.body)
        self.assertEqual(sql_expression, "`attribute` = -5")

        expression_ast = ast.parse("attribute == -1.5", mode="eval")
        sql_expression = ast_to_sql_helper.ConvertNode(expression_ast.body)
        self.assertEqual(sql_expression, "`attribute` = -1.5")

        expression_ast = ast.parse("attribute == +5", mode="eval")
        sql_expression = ast_to_sql_helper.ConvertNode(expression_ast.body)
        self.assertEqual(sql_expression, "`attribute` = 5")

        expression_ast = ast.parse(
            'attribute == "value" and message_identifier == -5', mode="eval"
        )
        sql_expression = ast_to_sql_helper.ConvertNode(expression_ast.body)
        self.assertEqual(
            sql_expression, "(`attribute` = 'value' AND `message_identifier` = -5)"
        )

        parameters = []
        sql_expression = ast_to_sql_helper.ConvertNode(
            expression_ast.body, parameters=parameters
        )
        self.assertEqual(
            sql_expression, "(`attribute` = ? AND `message_identifier` = ?)"
        )
        self.assertEqual(parameters, ["value", -5])

        expression_ast = ast.parse(
            "(first == 1 or second == 2) and third == 3", mode="eval"
        )
        sql_expression = ast_to_sql_helper.ConvertNode(expression_ast.body)
        self.assertEqual(
            sql_expression, "((`first` = 1 OR `second` = 2) AND `third` = 3)"
        )

        expression_ast = ast.parse('attribute == "a\'b\\"c"', mode="eval")
        sql_expression = ast_to_sql_helper.ConvertNode(expression_ast.body)
        self.assertEqual(sql_expression, "`attribute` = 'a''b\"c'")

        expression_ast = ast.parse("attribute == -other", mode="eval")
        with self.assertRaises(TypeError):
            ast_to_sql_helper.ConvertNode(expression_ast.body)

        expression_ast = ast.parse("attribute == (not 5)", mode="eval")
        with self.assertRaises(TypeError):
            ast_to_sql_helper.ConvertNode(expression_ast.body)

        expression_ast = ast.parse("attribute == True", mode="eval")
        sql_expression = ast_to_sql_helper.ConvertNode(expression_ast.body)
        self.assertEqual(sql_expression, "`attribute` = 1")

        expression_ast = ast.parse("attribute == None", mode="eval")
        with self.assertRaises(TypeError):
            ast_to_sql_helper.ConvertNode(expression_ast.body)

        expression_ast = ast.parse("1 == 1 == 1", mode="eval")
        with self.assertRaises(TypeError):
            ast_to_sql_helper.ConvertNode(expression_ast.body)

        expression_ast = ast.parse("attribute < 5", mode="eval")
        with self.assertRaises(TypeError):
            ast_to_sql_helper.ConvertNode(expression_ast.body)

        expression_ast = ast.parse("attribute and other == 1", mode="eval")
        with self.assertRaises(TypeError):
            ast_to_sql_helper.ConvertNode(expression_ast.body)

        with self.assertRaises(TypeError):
            ast_to_sql_helper.ConvertNode(
                ast.Compare(
                    left=ast.Name(id="attribute"), ops=[ast.Eq()], comparators=[]
                )
            )

        with self.assertRaises(TypeError):
            ast_to_sql_helper.ConvertNode(ast.BoolOp(op=ast.BitAnd(), values=[]))

        expression_ast = ast.parse("1 + 2", mode="eval")
        with self.assertRaises(TypeError):
            ast_to_sql_helper.ConvertNode(expression_ast.body)


class SQLiteSchemaHelperTest(test_lib.BaseTestCase):
    """Tests for the SQLite schema helper."""

    # pylint: disable=protected-access

    def testDeserializeValue(self):
        """Tests the DeserializeValue function."""
        test_schema_helper = sqlite_store.SQLiteSchemaHelper()

        value = test_schema_helper.DeserializeValue("bool", 0)
        self.assertFalse(value)

        value = test_schema_helper.DeserializeValue("bool", 1)
        self.assertTrue(value)

        value = test_schema_helper.DeserializeValue("int", 1)
        self.assertEqual(value, 1)

        value = test_schema_helper.DeserializeValue("str", "one")
        self.assertEqual(value, "one")

        value = test_schema_helper.DeserializeValue("timestamp", 1)
        self.assertEqual(value, 1)

        value = test_schema_helper.DeserializeValue(
            "AttributeContainerIdentifier", "test_container.5"
        )
        self.assertEqual(value.CopyToString(), "test_container.5")

        schema_helper.SchemaHelper.RegisterDataType(
            "test.Pair", {"json": test_lib.TestPairJSONAttributeSerializer()}
        )
        try:
            value = test_schema_helper.DeserializeValue(
                "test.Pair", '{"first": "a", "second": "b"}'
            )
            self.assertEqual(value, ("a", "b"))
        finally:
            schema_helper.SchemaHelper.DeregisterDataType("test.Pair")

        schema_helper.SchemaHelper.RegisterDataType("test.NoSerializer", {"json": None})
        try:
            with self.assertRaises(OSError):
                test_schema_helper.DeserializeValue("test.NoSerializer", '"a"')
            with self.assertRaises(OSError):
                test_schema_helper.SerializeValue("test.NoSerializer", "a")
        finally:
            schema_helper.SchemaHelper.DeregisterDataType("test.NoSerializer")

        with self.assertRaises(OSError):
            test_schema_helper.DeserializeValue("bogus", "value")

    def testGetStorageDataType(self):
        """Tests the GetStorageDataType function."""
        test_schema_helper = sqlite_store.SQLiteSchemaHelper()

        data_type = test_schema_helper.GetStorageDataType("bool")
        self.assertEqual(data_type, "INTEGER")

        data_type = test_schema_helper.GetStorageDataType("int")
        self.assertEqual(data_type, "INTEGER")

        data_type = test_schema_helper.GetStorageDataType("str")
        self.assertEqual(data_type, "TEXT")

        data_type = test_schema_helper.GetStorageDataType("timestamp")
        self.assertEqual(data_type, "BIGINT")

        data_type = test_schema_helper.GetStorageDataType(
            "AttributeContainerIdentifier"
        )
        self.assertEqual(data_type, "TEXT")

    def testSerializeValue(self):
        """Tests the SerializeValue function."""
        test_schema_helper = sqlite_store.SQLiteSchemaHelper()

        value = test_schema_helper.SerializeValue("bool", False)
        self.assertEqual(value, 0)

        value = test_schema_helper.SerializeValue("bool", True)
        self.assertEqual(value, 1)

        value = test_schema_helper.SerializeValue("int", 1)
        self.assertEqual(value, 1)

        value = test_schema_helper.SerializeValue("str", "one")
        self.assertEqual(value, "one")

        value = test_schema_helper.SerializeValue("timestamp", 1)
        self.assertEqual(value, 1)

        identifier = containers_interface.AttributeContainerIdentifier(
            name="test_container", sequence_number=5
        )
        value = test_schema_helper.SerializeValue(
            "AttributeContainerIdentifier", identifier
        )
        self.assertEqual(value, "test_container.5")

        value = test_schema_helper.SerializeValue(
            "AttributeContainerIdentifier", "test_container.5"
        )
        self.assertEqual(value, "test_container.5")

        schema_helper.SchemaHelper.RegisterDataType(
            "test.Pair", {"json": test_lib.TestPairJSONAttributeSerializer()}
        )
        try:
            value = test_schema_helper.SerializeValue("test.Pair", ("a", "b"))
            self.assertEqual(value, '{"first": "a", "second": "b"}')
        finally:
            schema_helper.SchemaHelper.DeregisterDataType("test.Pair")

        schema_helper.SchemaHelper.RegisterDataType(
            "test.List", {"json": _TestListJSONAttributeSerializer()}
        )
        try:
            value = test_schema_helper.SerializeValue("test.List", {"only"})
            self.assertEqual(value, '["only"]')
        finally:
            schema_helper.SchemaHelper.DeregisterDataType("test.List")

        schema_helper.SchemaHelper.RegisterDataType(
            "test.Set", {"json": _TestSetJSONAttributeSerializer()}
        )
        try:
            value = test_schema_helper.SerializeValue("test.Set", ["only"])
            self.assertEqual(value, '["only"]')
        finally:
            schema_helper.SchemaHelper.DeregisterDataType("test.Set")


class SQLiteSchemaHelperWithAttributeSerializerTest(test_lib.BaseTestCase):
    """Tests for the SQLite schema helper with attribute serializers."""

    def setUp(self):
        """Sets up the needed objects used throughout the test."""
        schema_helper.SchemaHelper.RegisterDataType(
            "test.Reference",
            {
                "json": _TestJSONReferenceAttributeSerializer(),
                "sqlite": _TestSQLiteReferenceAttributeSerializer(),
            },
        )

    def tearDown(self):
        """Cleans up the needed objects used throughout the test."""
        schema_helper.SchemaHelper.DeregisterDataType("test.Reference")

    def testGetStorageDataType(self):
        """Tests the GetStorageDataType function."""
        test_helper = sqlite_store.SQLiteSchemaHelper()

        data_type = test_helper.GetStorageDataType("test.Reference")
        self.assertEqual(data_type, "INTEGER")

        # Test with an attribute serializer without a storage data type.
        schema_helper.SchemaHelper.DeregisterDataType("test.Reference")
        schema_helper.SchemaHelper.RegisterDataType(
            "test.Reference",
            {"sqlite": _TestSQLiteUntypedReferenceAttributeSerializer()},
        )
        data_type = test_helper.GetStorageDataType("test.Reference")
        self.assertEqual(data_type, "TEXT")

        # Test with attribute serializers with an unsupported storage data type.
        for value in (
            "",
            "   ",
            0,
            False,
            [],
            int,
            "INTEGER\n",
            "INTEGER NOT NULL",
            "INTEGER, extra TEXT",
            "UNIQUE",
        ):

            class _TestSQLiteInvalidAttributeSerializer(
                _TestSQLiteReferenceAttributeSerializer
            ):
                """SQLite attribute serializer for testing purposes."""

                STORAGE_DATA_TYPE = value

            schema_helper.SchemaHelper.DeregisterDataType("test.Reference")
            schema_helper.SchemaHelper.RegisterDataType(
                "test.Reference", {"sqlite": _TestSQLiteInvalidAttributeSerializer()}
            )
            with self.subTest(value=value):
                with self.assertRaisesRegex(OSError, "storage data type"):
                    test_helper.GetStorageDataType("test.Reference")

    def testDeserializeValue(self):
        """Tests the DeserializeValue function."""
        test_helper = sqlite_store.SQLiteSchemaHelper()

        value = test_helper.DeserializeValue("test.Reference", 5)
        self.assertEqual(value.CopyToString(), "test_container.5")

        value = test_helper.DeserializeValue("test.Reference", '"test_container.5"')
        self.assertEqual(value.CopyToString(), "test_container.5")

        value = test_helper.DeserializeValue("test.Reference", None)
        self.assertIsNone(value)

    def testSerializeValue(self):
        """Tests the SerializeValue function."""
        test_helper = sqlite_store.SQLiteSchemaHelper()

        identifier = containers_interface.AttributeContainerIdentifier(
            name="test_container", sequence_number=5
        )
        value = test_helper.SerializeValue("test.Reference", identifier)
        self.assertEqual(value, 5)

        value = test_helper.SerializeValue("test.Reference", None)
        self.assertIsNone(value)


class SQLiteAttributeContainerStoreTest(test_lib.BaseTestCase):
    """Tests for the SQLite-based storage file object."""

    # pylint: disable=protected-access

    def setUp(self):
        """Sets up the needed objects used throughout the test."""
        containers_manager.AttributeContainersManager.RegisterAttributeContainer(
            test_lib.TestAttributeContainer
        )

    def tearDown(self):
        """Cleans up the needed objects used throughout the test."""
        containers_manager.AttributeContainersManager.DeregisterAttributeContainer(
            test_lib.TestAttributeContainer
        )

    def testCheckStorageMetadata(self):
        """Tests the _CheckStorageMetadata function."""
        test_store = sqlite_store.SQLiteAttributeContainerStore()

        metadata_values = {
            "format_version": f"{test_store._FORMAT_VERSION:d}",
            "serialization_format": "json",
        }
        test_store._CheckStorageMetadata(metadata_values)

        metadata_values["format_version"] = "bogus"
        with self.assertRaises(OSError):
            test_store._CheckStorageMetadata(metadata_values)

        metadata_values["format_version"] = "1"
        with self.assertRaises(OSError):
            test_store._CheckStorageMetadata(metadata_values)

        with self.assertRaises(OSError):
            test_store._CheckStorageMetadata(metadata_values, check_readable_only=True)

        next_format_version = test_store._FORMAT_VERSION + 1
        metadata_values["format_version"] = f"{next_format_version:d}"
        with self.assertRaises(OSError):
            test_store._CheckStorageMetadata(metadata_values)

        with self.assertRaises(OSError):
            test_store._CheckStorageMetadata({"serialization_format": "json"})

        metadata_values["format_version"] = f"{test_store._FORMAT_VERSION:d}"
        metadata_values["serialization_format"] = "bogus"
        with self.assertRaises(OSError):
            test_store._CheckStorageMetadata(metadata_values)

        metadata_values["serialization_format"] = "json"

    def testCreateAttributeContainerFromRow(self):
        """Tests the _CreateAttributeContainerFromRow function."""
        test_store = sqlite_store.SQLiteAttributeContainerStore()

        container = test_store._CreateAttributeContainerFromRow(
            "test_container", ["attribute"], ("value",), 0
        )
        self.assertEqual(container.attribute, "value")

        with self.assertRaises(OSError):
            test_store._CreateAttributeContainerFromRow(
                "bogus", ["attribute"], ("value",), 0
            )

        containers_manager.AttributeContainersManager.RegisterAttributeContainer(
            _TestUnsupportedTypeContainer
        )
        try:
            with self.assertRaises(OSError):
                test_store._CreateAttributeContainerFromRow(
                    "test_unsupported", ["bad_attribute"], ("value",), 0
                )
        finally:
            containers_manager.AttributeContainersManager.DeregisterAttributeContainer(
                _TestUnsupportedTypeContainer
            )

    def testCreateAttributeContainerTable(self):
        """Tests the _CreateAttributeContainerTable function."""
        attribute_container = test_lib.TestAttributeContainer()

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                test_store._CreateAttributeContainerTable(
                    attribute_container.CONTAINER_TYPE
                )

                with self.assertRaises(OSError):
                    test_store._CreateAttributeContainerTable(
                        attribute_container.CONTAINER_TYPE
                    )

                with self.assertRaises(OSError):
                    test_store._CreateAttributeContainerTable("bogus")

            finally:
                test_store.Close()

    # TODO: add tests for _Flush

    def testFailedFlushWriteCachePreservesHeader(self):
        """Tests that a failed _FlushWriteCache does not mutate write_cache."""
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                write_cache = [["attribute"], ["value1"]]
                with self.assertRaises(OSError):
                    test_store._FlushWriteCache("nonexistent_table", write_cache)

                self.assertEqual(write_cache[0], ["attribute"])
            finally:
                test_store.Close()

    def testGetAttributeContainersWithFilter(self):
        """Tests the _GetAttributeContainersWithFilter function."""
        attribute_container = test_lib.TestAttributeContainer()
        attribute_container.attribute = "8f0bf95a7959baad9666b21a7feed79d"

        column_names = ["attribute"]

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                containers = list(
                    test_store._GetAttributeContainersWithFilter(
                        attribute_container.CONTAINER_TYPE, column_names=column_names
                    )
                )
                self.assertEqual(len(containers), 0)

                test_store.AddAttributeContainer(attribute_container)

                containers = list(
                    test_store._GetAttributeContainersWithFilter(
                        attribute_container.CONTAINER_TYPE, column_names=column_names
                    )
                )
                self.assertEqual(len(containers), 1)

                filter_expression = 'attribute == "8f0bf95a7959baad9666b21a7feed79d"'
                containers = list(
                    test_store._GetAttributeContainersWithFilter(
                        attribute_container.CONTAINER_TYPE,
                        column_names=column_names,
                        filter_expression=filter_expression,
                    )
                )
                self.assertEqual(len(containers), 1)

                filter_expression = 'attribute != "8f0bf95a7959baad9666b21a7feed79d"'
                containers = list(
                    test_store._GetAttributeContainersWithFilter(
                        attribute_container.CONTAINER_TYPE,
                        column_names=column_names,
                        filter_expression=filter_expression,
                    )
                )
                self.assertEqual(len(containers), 0)

                containers = list(
                    test_store._GetAttributeContainersWithFilter(
                        "bogus", column_names=column_names
                    )
                )
                self.assertEqual(len(containers), 0)

                containers = list(
                    test_store._GetAttributeContainersWithFilter(
                        attribute_container.CONTAINER_TYPE,
                        column_names=column_names,
                        order_by="attribute",
                    )
                )
                self.assertEqual(len(containers), 1)

                with self.assertRaises(OSError):
                    list(
                        test_store._GetAttributeContainersWithFilter(
                            attribute_container.CONTAINER_TYPE,
                            column_names=["attribute"],
                            order_by="nonexistent_column",
                        )
                    )

                test_store._attribute_container_sequence_numbers["bogus"] = 1
                with self.assertRaises(OSError):
                    list(
                        test_store._GetAttributeContainersWithFilter(
                            "bogus", column_names=column_names
                        )
                    )

            finally:
                test_store.Close()

    def testGetNumberOfAttributeContainerRows(self):
        """Tests the _GetNumberOfAttributeContainerRows function."""
        attribute_container = test_lib.TestAttributeContainer()

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                number_of_containers = test_store._GetNumberOfAttributeContainerRows(
                    attribute_container.CONTAINER_TYPE
                )
                self.assertEqual(number_of_containers, 0)

                test_store.AddAttributeContainer(attribute_container)

                number_of_containers = test_store._GetNumberOfAttributeContainerRows(
                    attribute_container.CONTAINER_TYPE
                )
                self.assertEqual(number_of_containers, 1)

                # Test for a supported container type that does not have a table
                # present in the storage file.
                query = f"DROP TABLE {attribute_container.CONTAINER_TYPE:s}"
                test_store._cursor.execute(query)
                number_of_containers = test_store._GetNumberOfAttributeContainerRows(
                    attribute_container.CONTAINER_TYPE
                )
                self.assertEqual(number_of_containers, 0)

                test_store._cursor.execute(
                    "CREATE TABLE no_rowid (id INTEGER PRIMARY KEY) WITHOUT ROWID"
                )
                with self.assertRaises(OSError):
                    test_store._GetNumberOfAttributeContainerRows("no_rowid")

            finally:
                test_store.Close()

    def testHasTable(self):
        """Tests the _HasTable function."""
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                test_store._CreateAttributeContainerTable("test_container")

                result = test_store._HasTable("test_container")
                self.assertTrue(result)

                result = test_store._HasTable("bogus")
                self.assertFalse(result)

                setattr(test_store, "_HAS_TABLE_QUERY", "INVALID SQL ?")
                with self.assertRaises(OSError):
                    test_store._HasTable("test_container")

            finally:
                test_store.Close()

    # TODO: add tests for _ReadAndCheckStorageMetadata

    def testMetadataErrorsAndWritableReopen(self):
        """Tests metadata error handling and reopening an existing store writable."""
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)
            test_store.Close()

            test_store.Open(path=test_path, read_only=False)
            try:
                with self.assertRaises(OSError):
                    test_store._WriteMetadata()

                test_store._cursor.execute("DROP TABLE metadata")
                with self.assertRaises(OSError):
                    test_store._ReadMetadata()

                with self.assertRaises(OSError):
                    test_store._UpdateStorageMetadataFormatVersion()

                with self.assertRaises(OSError):
                    test_store._WriteMetadataValue("key", "value")
            finally:
                test_store.Close()

    def testRaiseIfNotReadable(self):
        """Tests the _RaiseIfNotReadable function."""
        test_store = sqlite_store.SQLiteAttributeContainerStore()

        with self.assertRaises(OSError):
            test_store._RaiseIfNotReadable()

    def testRaiseIfNotWritable(self):
        """Tests the _RaiseIfNotWritable function."""
        test_store = sqlite_store.SQLiteAttributeContainerStore()

        with self.assertRaises(OSError):
            test_store._RaiseIfNotWritable()

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.sqlite")
            test_store.Open(path=test_path, read_only=False)
            test_store.Close()

            test_store.Open(path=test_path, read_only=True)
            try:
                with self.assertRaises(OSError):
                    test_store._RaiseIfNotWritable()
            finally:
                test_store.Close()

    def testWriteExistingAttributeContainer(self):
        """Tests the _WriteExistingAttributeContainer function."""
        attribute_container = test_lib.TestAttributeContainer()

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                number_of_containers = test_store._GetNumberOfAttributeContainerRows(
                    attribute_container.CONTAINER_TYPE
                )
                self.assertEqual(number_of_containers, 0)

                test_store._WriteNewAttributeContainer(attribute_container)

                number_of_containers = test_store._GetNumberOfAttributeContainerRows(
                    attribute_container.CONTAINER_TYPE
                )
                self.assertEqual(number_of_containers, 1)

                test_store._WriteExistingAttributeContainer(attribute_container)

                number_of_containers = test_store._GetNumberOfAttributeContainerRows(
                    attribute_container.CONTAINER_TYPE
                )
                self.assertEqual(number_of_containers, 1)

                profiler = profilers.StorageProfiler("update", temp_directory)
                profiler.Start()
                test_store.SetStorageProfiler(profiler)
                try:
                    test_store._WriteExistingAttributeContainer(attribute_container)
                finally:
                    test_store.SetStorageProfiler(None)
                    profiler.Stop()

                container_without_identifier = test_lib.TestAttributeContainer()
                container_without_identifier.SetIdentifier(None)
                with self.assertRaises(OSError):
                    test_store._WriteExistingAttributeContainer(
                        container_without_identifier
                    )

                unregistered = _TestUnregisteredContainer()
                with self.assertRaises(OSError):
                    test_store._WriteExistingAttributeContainer(unregistered)

                manager = containers_manager.AttributeContainersManager
                manager.RegisterAttributeContainer(_TestUnsupportedTypeContainer)
                try:
                    with self.assertRaises(OSError):
                        test_store._WriteExistingAttributeContainer(
                            _TestUnsupportedTypeContainer()
                        )
                finally:
                    manager.DeregisterAttributeContainer(_TestUnsupportedTypeContainer)

                test_store._cursor.execute(
                    f"DROP TABLE {attribute_container.CONTAINER_TYPE:s}"
                )
                with self.assertRaises(OSError):
                    test_store._WriteExistingAttributeContainer(attribute_container)

            finally:
                test_store.Close()

    def testWriteNewAttributeContainer(self):
        """Tests the _WriteNewAttributeContainer function."""
        attribute_container = test_lib.TestAttributeContainer()

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                number_of_containers = test_store._GetNumberOfAttributeContainerRows(
                    attribute_container.CONTAINER_TYPE
                )
                self.assertEqual(number_of_containers, 0)

                test_store._WriteNewAttributeContainer(attribute_container)

                number_of_containers = test_store._GetNumberOfAttributeContainerRows(
                    attribute_container.CONTAINER_TYPE
                )
                self.assertEqual(number_of_containers, 1)

                with self.assertRaises(OSError):
                    test_store._WriteNewAttributeContainer(_TestUnregisteredContainer())

            finally:
                test_store.Close()

    def testAddAttributeContainer(self):
        """Tests the AddAttributeContainer function."""
        attribute_container = test_lib.TestAttributeContainer()

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                number_of_containers = test_store.GetNumberOfAttributeContainers(
                    attribute_container.CONTAINER_TYPE
                )
                self.assertEqual(number_of_containers, 0)

                test_store.AddAttributeContainer(attribute_container)

                number_of_containers = test_store.GetNumberOfAttributeContainers(
                    attribute_container.CONTAINER_TYPE
                )
                self.assertEqual(number_of_containers, 1)

            finally:
                test_store.Close()

            with self.assertRaises(OSError):
                test_store.AddAttributeContainer(attribute_container)

    def testCheckSupportedFormat(self):
        """Tests the CheckSupportedFormat function."""
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            missing_path = os.path.join(temp_directory, "missing.sqlite")
            self.assertFalse(
                sqlite_store.SQLiteAttributeContainerStore.CheckSupportedFormat(
                    missing_path
                )
            )

            other_path = os.path.join(temp_directory, "other.sqlite")
            connection = sqlite3.connect(other_path)
            try:
                connection.execute("CREATE TABLE other (id INTEGER)")
                connection.commit()
            finally:
                connection.close()

            self.assertFalse(
                sqlite_store.SQLiteAttributeContainerStore.CheckSupportedFormat(
                    other_path
                )
            )

            acstore_path = os.path.join(temp_directory, "acstore.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=acstore_path, read_only=False)
            test_store.Close()

            self.assertTrue(
                sqlite_store.SQLiteAttributeContainerStore.CheckSupportedFormat(
                    acstore_path
                )
            )

            bad_version_path = os.path.join(temp_directory, "bad_version.sqlite")
            connection = sqlite3.connect(bad_version_path)
            try:
                connection.execute("CREATE TABLE metadata (key TEXT, value TEXT)")
                connection.execute(
                    "INSERT INTO metadata (key, value) VALUES (?, ?)",
                    ("format_version", "not_an_int"),
                )
                connection.commit()
            finally:
                connection.close()

            self.assertFalse(
                sqlite_store.SQLiteAttributeContainerStore.CheckSupportedFormat(
                    bad_version_path
                )
            )

            future_version_path = os.path.join(temp_directory, "future_version.sqlite")
            connection = sqlite3.connect(future_version_path)
            try:
                connection.execute("CREATE TABLE metadata (key TEXT, value TEXT)")
                connection.execute(
                    "INSERT INTO metadata (key, value) VALUES (?, ?)",
                    ("format_version", "99999999"),
                )
                connection.execute(
                    "INSERT INTO metadata (key, value) VALUES (?, ?)",
                    ("serialization_format", "json"),
                )
                connection.commit()
            finally:
                connection.close()

            self.assertFalse(
                sqlite_store.SQLiteAttributeContainerStore.CheckSupportedFormat(
                    future_version_path
                )
            )

            bad_format_path = os.path.join(temp_directory, "bad_format.sqlite")
            connection = sqlite3.connect(bad_format_path)
            try:
                connection.execute("CREATE TABLE metadata (key TEXT, value TEXT)")
                connection.execute(
                    "INSERT INTO metadata (key, value) VALUES (?, ?)",
                    ("format_version", "20230312"),
                )
                connection.execute(
                    "INSERT INTO metadata (key, value) VALUES (?, ?)",
                    ("serialization_format", "pickle"),
                )
                connection.commit()
            finally:
                connection.close()

            self.assertFalse(
                sqlite_store.SQLiteAttributeContainerStore.CheckSupportedFormat(
                    bad_format_path
                )
            )

            one_column_path = os.path.join(temp_directory, "one_column.sqlite")
            connection = sqlite3.connect(one_column_path)
            try:
                connection.execute("CREATE TABLE metadata (id INTEGER)")
                connection.execute("INSERT INTO metadata VALUES (1)")
                connection.commit()
            finally:
                connection.close()

            self.assertFalse(
                sqlite_store.SQLiteAttributeContainerStore.CheckSupportedFormat(
                    one_column_path
                )
            )

    def testCloseClearsCacheAndBlocksReads(self):
        """Tests that Close clears cache and blocks subsequent reads."""
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            path1 = os.path.join(temp_directory, "store1.sqlite")
            path2 = os.path.join(temp_directory, "store2.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()

            test_store.Open(path=path1, read_only=False)
            first_container = test_lib.TestAttributeContainer()
            first_container.attribute = "from_store_1"
            test_store.AddAttributeContainer(first_container)
            test_store.Close()

            with self.assertRaises(OSError):
                test_store.GetAttributeContainerByIndex("test_container", 0)

            with self.assertRaises(OSError):
                test_store.GetAttributeContainers("test_container")

            test_store.Open(path=path2, read_only=False)
            try:
                second_container = test_lib.TestAttributeContainer()
                second_container.attribute = "from_store_2"
                test_store.AddAttributeContainer(second_container)

                cached = test_store.GetAttributeContainerByIndex("test_container", 0)
                self.assertEqual(cached.attribute, "from_store_2")
            finally:
                test_store.Close()

    def testCloseReleasesConnectionOnFlushError(self):
        """Tests that Close closes the connection even when _Flush fails."""
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "close_err.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            test_store._write_cache["nonexistent_table"] = [["attribute"], ["value"]]
            with self.assertRaises(OSError):
                test_store.Close()

            self.assertFalse(test_store._is_open)
            self.assertIsNone(test_store._connection)

    def testFailedAddDoesNotShiftSequenceNumbers(self):
        """Tests that a failed AddAttributeContainer leaves identifiers aligned."""
        containers_manager.AttributeContainersManager.RegisterAttributeContainer(
            _TestUnsupportedTypeContainer
        )
        try:
            with tempfile.TemporaryDirectory(
                ignore_cleanup_errors=True
            ) as temp_directory:
                test_path = os.path.join(temp_directory, "acstore.sqlite")
                test_store = sqlite_store.SQLiteAttributeContainerStore()
                test_store.Open(path=test_path, read_only=False)

                try:
                    with self.assertRaises(OSError):
                        test_store.AddAttributeContainer(
                            _TestUnsupportedTypeContainer()
                        )

                    self.assertEqual(
                        test_store.GetNumberOfAttributeContainers("test_unsupported"), 0
                    )
                finally:
                    test_store.Close()

        finally:
            containers_manager.AttributeContainersManager.DeregisterAttributeContainer(
                _TestUnsupportedTypeContainer
            )

    def testFilterExpressionSafetyAndPrecedence(self):
        """Tests filter expressions with quotes, column-name strings, and grouping."""
        containers_manager.AttributeContainersManager.RegisterAttributeContainer(
            _TestMultiColumnContainer
        )
        try:
            with tempfile.TemporaryDirectory(
                ignore_cleanup_errors=True
            ) as temp_directory:
                test_path = os.path.join(temp_directory, "acstore.sqlite")
                test_store = sqlite_store.SQLiteAttributeContainerStore()
                test_store.Open(path=test_path, read_only=False)

                try:
                    first_container = test_lib.TestAttributeContainer()
                    first_container.attribute = "plain"
                    second_container = test_lib.TestAttributeContainer()
                    second_container.attribute = 'say "hi"'
                    test_store.AddAttributeContainer(first_container)
                    test_store.AddAttributeContainer(second_container)

                    # String equal to column name must not match all rows.
                    containers = list(
                        test_store.GetAttributeContainers(
                            "test_container",
                            filter_expression='attribute == "attribute"',
                        )
                    )
                    self.assertEqual(len(containers), 0)

                    # Strings containing double quotes must match cleanly.
                    containers = list(
                        test_store.GetAttributeContainers(
                            "test_container",
                            filter_expression="attribute == 'say \"hi\"'",
                        )
                    )
                    self.assertEqual(len(containers), 1)
                    self.assertEqual(containers[0].attribute, 'say "hi"')

                    # SQL injection payload must be treated as a plain string value.
                    containers = list(
                        test_store.GetAttributeContainers(
                            "test_container",
                            filter_expression="attribute == '\" OR 1=1 --'",
                        )
                    )
                    self.assertEqual(len(containers), 0)

                    # (first == 1 or second == 2) and third == 3 must respect
                    # parentheses.
                    test_store.AddAttributeContainer(
                        _TestMultiColumnContainer(first=1, second=0, third=99)
                    )
                    test_store.AddAttributeContainer(
                        _TestMultiColumnContainer(first=1, second=0, third=3)
                    )
                    containers = list(
                        test_store.GetAttributeContainers(
                            "test_multi",
                            filter_expression=(
                                "(first == 1 or second == 2) and third == 3"
                            ),
                        )
                    )
                    self.assertEqual(len(containers), 1)
                    self.assertEqual(containers[0].third, 3)

                finally:
                    test_store.Close()

        finally:
            containers_manager.AttributeContainersManager.DeregisterAttributeContainer(
                _TestMultiColumnContainer
            )

    def testGetAttributeContainerByIdentifier(self):
        """Tests the GetAttributeContainerByIdentifier function."""
        attribute_container = test_lib.TestAttributeContainer()

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                test_store.AddAttributeContainer(attribute_container)

                identifier = attribute_container.GetIdentifier()

                container = test_store.GetAttributeContainerByIdentifier(
                    attribute_container.CONTAINER_TYPE, identifier
                )
                self.assertIsNotNone(container)

                identifier.sequence_number = 99

                container = test_store.GetAttributeContainerByIdentifier(
                    attribute_container.CONTAINER_TYPE, identifier
                )
                self.assertIsNone(container)

            finally:
                test_store.Close()

    def testGetAttributeContainerByIdentifierValidation(self):
        """Tests identifier name matching and None sequence_number handling."""
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "ident.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                container = test_lib.TestAttributeContainer()
                container.attribute = "value"
                test_store.AddAttributeContainer(container)

                wrong_type_identifier = (
                    containers_interface.AttributeContainerIdentifier(
                        name="other_container", sequence_number=1
                    )
                )
                self.assertIsNone(
                    test_store.GetAttributeContainerByIdentifier(
                        "test_container", wrong_type_identifier
                    )
                )

                none_sequence_number_identifier = (
                    containers_interface.AttributeContainerIdentifier(
                        name="test_container", sequence_number=None
                    )
                )
                self.assertIsNone(
                    test_store.GetAttributeContainerByIdentifier(
                        "test_container", none_sequence_number_identifier
                    )
                )
            finally:
                test_store.Close()

    def testGetAttributeContainerByIndex(self):
        """Tests the GetAttributeContainerByIndex function."""
        attribute_container = test_lib.TestAttributeContainer()

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                container = test_store.GetAttributeContainerByIndex(
                    attribute_container.CONTAINER_TYPE, 0
                )
                self.assertIsNone(container)

                test_store.AddAttributeContainer(attribute_container)

                container = test_store.GetAttributeContainerByIndex(
                    attribute_container.CONTAINER_TYPE, 0
                )
                self.assertIsNotNone(container)

                container = test_store.GetAttributeContainerByIndex("bogus", 0)
                self.assertIsNone(container)

                # Test reading from the database instead of the write cache.
                test_store._CommitWriteCache(attribute_container.CONTAINER_TYPE)

                profiler = profilers.StorageProfiler("by_index", temp_directory)
                profiler.Start()
                test_store.SetStorageProfiler(profiler)
                try:
                    test_store._attribute_container_cache.clear()
                    container = test_store.GetAttributeContainerByIndex(
                        attribute_container.CONTAINER_TYPE, 0
                    )
                    self.assertIsNotNone(container)
                finally:
                    test_store.SetStorageProfiler(None)
                    profiler.Stop()

                test_store._attribute_container_cache.clear()
                test_store._attribute_container_sequence_numbers["bogus"] = 1
                with self.assertRaises(OSError):
                    test_store.GetAttributeContainerByIndex("bogus", 0)

                test_store._attribute_container_cache.clear()
                test_store._cursor.execute(
                    f"DROP TABLE {attribute_container.CONTAINER_TYPE:s}"
                )
                with self.assertRaises(OSError):
                    test_store.GetAttributeContainerByIndex(
                        attribute_container.CONTAINER_TYPE, 0
                    )

            finally:
                test_store.Close()

    def testGetAttributeContainerByIndexFromWriteCache(self):
        """Tests the GetAttributeContainerByIndex function on the write cache."""
        container_type = test_lib.TestAttributeContainer.CONTAINER_TYPE

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "write_cache.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                # Add more attribute containers than fit in the write cache, so that
                # some are stored in the database and others only in the write cache.
                number_of_containers = test_store._MAXIMUM_WRITE_CACHE_SIZE + 10
                for index in range(number_of_containers):
                    attribute_container = test_lib.TestAttributeContainer()
                    attribute_container.attribute = f"value{index:d}"
                    test_store.AddAttributeContainer(attribute_container)

                write_cache_size = len(test_store._write_cache[container_type])
                self.assertGreater(write_cache_size, 1)
                self.assertLess(write_cache_size, number_of_containers)

                for index in range(number_of_containers):
                    container = test_store.GetAttributeContainerByIndex(
                        container_type, index
                    )
                    self.assertEqual(container.attribute, f"value{index:d}")

                    identifier = container.GetIdentifier()
                    self.assertEqual(identifier.sequence_number, index + 1)

                container = test_store.GetAttributeContainerByIndex(
                    container_type, number_of_containers
                )
                self.assertIsNone(container)

                # Test that reading does not commit the write cache.
                self.assertEqual(
                    len(test_store._write_cache[container_type]), write_cache_size
                )
            finally:
                test_store.Close()

            test_store.Open(path=test_path, read_only=True)

            try:
                containers = list(test_store.GetAttributeContainers(container_type))
                self.assertEqual(
                    [container.attribute for container in containers],
                    [f"value{index:d}" for index in range(number_of_containers)],
                )
            finally:
                test_store.Close()

    def testGetAttributeContainers(self):
        """Tests the GetAttributeContainers function."""
        attribute_container = test_lib.TestAttributeContainer()
        attribute_container.attribute = "8f0bf95a7959baad9666b21a7feed79d"

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                containers = list(
                    test_store.GetAttributeContainers(
                        attribute_container.CONTAINER_TYPE
                    )
                )
                self.assertEqual(len(containers), 0)

                test_store.AddAttributeContainer(attribute_container)

                containers = list(
                    test_store.GetAttributeContainers(
                        attribute_container.CONTAINER_TYPE
                    )
                )
                self.assertEqual(len(containers), 1)

                filter_expression = 'attribute == "8f0bf95a7959baad9666b21a7feed79d"'
                containers = list(
                    test_store.GetAttributeContainers(
                        attribute_container.CONTAINER_TYPE,
                        filter_expression=filter_expression,
                    )
                )
                self.assertEqual(len(containers), 1)

                filter_expression = 'attribute != "8f0bf95a7959baad9666b21a7feed79d"'
                containers = list(
                    test_store.GetAttributeContainers(
                        attribute_container.CONTAINER_TYPE,
                        filter_expression=filter_expression,
                    )
                )
                self.assertEqual(len(containers), 0)

                with self.assertRaises(OSError):
                    list(test_store.GetAttributeContainers("bogus"))

                with self.assertRaises(TypeError):
                    list(
                        test_store.GetAttributeContainers(
                            attribute_container.CONTAINER_TYPE,
                            filter_expression="attribute",
                        )
                    )

                generator = test_store.GetAttributeContainers(
                    attribute_container.CONTAINER_TYPE
                )
                first = next(generator)
                self.assertEqual(first.attribute, "8f0bf95a7959baad9666b21a7feed79d")

            finally:
                test_store.Close()

            # Garbage-collecting an unexhausted generator after Close must not error.
            del generator
            gc.collect()

    def testGetNumberOfAttributeContainers(self):
        """Tests the GetNumberOfAttributeContainers function."""
        attribute_container = test_lib.TestAttributeContainer()

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                number_of_containers = test_store.GetNumberOfAttributeContainers(
                    attribute_container.CONTAINER_TYPE
                )
                self.assertEqual(number_of_containers, 0)

                test_store.AddAttributeContainer(attribute_container)

                number_of_containers = test_store.GetNumberOfAttributeContainers(
                    attribute_container.CONTAINER_TYPE
                )
                self.assertEqual(number_of_containers, 1)

                number_of_containers = test_store.GetNumberOfAttributeContainers(
                    "bogus"
                )
                self.assertEqual(number_of_containers, 0)

            finally:
                test_store.Close()

    def testHasAttributeContainers(self):
        """Tests the HasAttributeContainers function."""
        attribute_container = test_lib.TestAttributeContainer()

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                result = test_store.HasAttributeContainers(
                    attribute_container.CONTAINER_TYPE
                )
                self.assertFalse(result)

                test_store.AddAttributeContainer(attribute_container)

                result = test_store.HasAttributeContainers(
                    attribute_container.CONTAINER_TYPE
                )
                self.assertTrue(result)

                result = test_store.HasAttributeContainers("bogus")
                self.assertFalse(result)

            finally:
                test_store.Close()

    def testLateRegisteredContainerType(self):
        """Tests registering a container type after opening an existing store."""
        manager = containers_manager.AttributeContainersManager
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "late.sqlite")

            manager.RegisterAttributeContainer(_TestMixedCaseSQLiteContainer)
            try:
                writer_store = sqlite_store.SQLiteAttributeContainerStore()
                writer_store.Open(path=test_path, read_only=False)
                try:
                    writer_store.AddAttributeContainer(
                        _TestMixedCaseSQLiteContainer(attribute="row1")
                    )
                    writer_store.AddAttributeContainer(
                        _TestMixedCaseSQLiteContainer(attribute="row2")
                    )
                finally:
                    writer_store.Close()
            finally:
                manager.DeregisterAttributeContainer(_TestMixedCaseSQLiteContainer)

            reopened_store = sqlite_store.SQLiteAttributeContainerStore()
            reopened_store.Open(path=test_path, read_only=False)
            manager.RegisterAttributeContainer(_TestMixedCaseSQLiteContainer)
            try:
                self.assertEqual(
                    reopened_store.GetNumberOfAttributeContainers(
                        "TestMixedCaseSQLite"
                    ),
                    2,
                )
                self.assertTrue(
                    reopened_store.HasAttributeContainers("TestMixedCaseSQLite")
                )

                third_container = _TestMixedCaseSQLiteContainer(attribute="row3")
                reopened_store.AddAttributeContainer(third_container)
                self.assertEqual(third_container.GetIdentifier().sequence_number, 3)

                third_container.attribute = "row3_updated"
                reopened_store.UpdateAttributeContainer(third_container)

                rows = [
                    container.attribute
                    for container in reopened_store.GetAttributeContainers(
                        "TestMixedCaseSQLite"
                    )
                ]
                self.assertEqual(rows, ["row1", "row2", "row3_updated"])
            finally:
                reopened_store.Close()
                manager.DeregisterAttributeContainer(_TestMixedCaseSQLiteContainer)

    def testMixedCaseContainerTypeReopen(self):
        """Tests writing and reopening a store with a mixed-case container type."""
        containers_manager.AttributeContainersManager.RegisterAttributeContainer(
            _TestMixedCaseSQLiteContainer
        )
        try:
            with tempfile.TemporaryDirectory(
                ignore_cleanup_errors=True
            ) as temp_directory:
                test_path = os.path.join(temp_directory, "mixed.sqlite")
                test_store = sqlite_store.SQLiteAttributeContainerStore()
                test_store.Open(path=test_path, read_only=False)
                try:
                    test_store.AddAttributeContainer(
                        _TestMixedCaseSQLiteContainer(attribute="hello")
                    )
                finally:
                    test_store.Close()

                reopened = sqlite_store.SQLiteAttributeContainerStore()
                reopened.Open(path=test_path, read_only=True)
                try:
                    self.assertEqual(
                        reopened.GetNumberOfAttributeContainers("TestMixedCaseSQLite"),
                        1,
                    )
                    containers = list(
                        reopened.GetAttributeContainers("TestMixedCaseSQLite")
                    )
                    self.assertEqual(len(containers), 1)
                    self.assertEqual(containers[0].attribute, "hello")
                finally:
                    reopened.Close()
        finally:
            containers_manager.AttributeContainersManager.DeregisterAttributeContainer(
                _TestMixedCaseSQLiteContainer
            )

    def testOpenAndCloseErrors(self):
        """Tests Open and Close error handling."""
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "open_close.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()

            with self.assertRaises(OSError):
                test_store.Close()

            with self.assertRaises(ValueError):
                test_store.Open(path=None)

            missing_path = os.path.join(temp_directory, "missing.sqlite")
            with self.assertRaises(OSError):
                test_store.Open(path=missing_path, read_only=True)

            test_store.Open(path=test_path, read_only=False)
            try:
                with self.assertRaises(OSError):
                    test_store.Open(path=test_path, read_only=False)
            finally:
                test_store.Close()

    def testOpenOnlyCountsExistingContainerTables(self):
        """Tests that Open only counts rows for existing container tables."""
        attribute_container = test_lib.TestAttributeContainer()

        class _TestCountingSQLiteAttributeContainerStore(
            sqlite_store.SQLiteAttributeContainerStore
        ):
            """SQLite store subclass that records row-count probes."""

            def __init__(self):
                """Initializes a counting SQLite attribute container store."""
                super().__init__()
                self.counted_container_types = []

            def _GetMaximumRowIdentifier(self, container_type):
                """Retrieves the maximum row identifier of an existing table.

                Args:
                  container_type (str): attribute container type.

                Returns:
                  int: maximum row identifier or 0 if the table is empty.
                """
                self.counted_container_types.append(container_type)
                return super()._GetMaximumRowIdentifier(container_type)

        containers_manager.AttributeContainersManager.RegisterAttributeContainer(
            _TestMultiColumnContainer
        )
        try:
            with tempfile.TemporaryDirectory(
                ignore_cleanup_errors=True
            ) as temp_directory:
                test_path = os.path.join(temp_directory, "acstore.sqlite")
                test_store = _TestCountingSQLiteAttributeContainerStore()
                test_store.Open(path=test_path, read_only=False)
                try:
                    self.assertEqual(test_store.counted_container_types, [])
                    test_store.AddAttributeContainer(attribute_container)
                finally:
                    test_store.Close()

                # Populated AUTOINCREMENT tables are resolved from sqlite_sequence
                # without per-table MAX(_ROWID_) queries.
                test_store = _TestCountingSQLiteAttributeContainerStore()
                test_store.Open(path=test_path, read_only=True)
                try:
                    self.assertEqual(test_store.counted_container_types, [])
                    self.assertEqual(
                        test_store.GetNumberOfAttributeContainers(
                            attribute_container.CONTAINER_TYPE
                        ),
                        1,
                    )
                    self.assertEqual(
                        test_store.GetNumberOfAttributeContainers(
                            _TestMultiColumnContainer.CONTAINER_TYPE
                        ),
                        0,
                    )
                finally:
                    test_store.Close()

                # Existing tables absent from sqlite_sequence fall back to
                # _GetMaximumRowIdentifier without querying absent tables.
                connection = sqlite3.connect(test_path)
                try:
                    connection.execute("DELETE FROM sqlite_sequence")
                    connection.commit()
                finally:
                    connection.close()

                test_store = _TestCountingSQLiteAttributeContainerStore()
                test_store.Open(path=test_path, read_only=True)
                try:
                    self.assertEqual(
                        test_store.counted_container_types,
                        [attribute_container.CONTAINER_TYPE],
                    )
                    self.assertEqual(
                        test_store.GetNumberOfAttributeContainers(
                            attribute_container.CONTAINER_TYPE
                        ),
                        1,
                    )
                    self.assertEqual(
                        test_store.GetNumberOfAttributeContainers(
                            _TestMultiColumnContainer.CONTAINER_TYPE
                        ),
                        0,
                    )
                finally:
                    test_store.Close()
        finally:
            containers_manager.AttributeContainersManager.DeregisterAttributeContainer(
                _TestMultiColumnContainer
            )

    def testReadCacheCopies(self):
        """Tests that only a writable store copies cached containers."""
        attribute_container = test_lib.TestAttributeContainer()
        attribute_container.attribute = "original"
        container_type = attribute_container.CONTAINER_TYPE

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "read_cache.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                test_store.AddAttributeContainer(attribute_container)
                self.assertEqual(len(test_store._attribute_container_cache), 0)

                container = test_store.GetAttributeContainerByIndex(container_type, 0)
                self.assertIsNot(container, attribute_container)
                self.assertEqual(len(test_store._attribute_container_cache), 1)

                container.attribute = "changed"
                container = test_store.GetAttributeContainerByIndex(container_type, 0)
                self.assertEqual(container.attribute, "original")
            finally:
                test_store.Close()

            test_store.Open(path=test_path, read_only=True)

            try:
                container = test_store.GetAttributeContainerByIndex(container_type, 0)
                self.assertEqual(container.attribute, "original")
                self.assertIs(
                    test_store.GetAttributeContainerByIndex(container_type, 0),
                    container,
                )
            finally:
                test_store.Close()

    def testReadCacheIsolatesReusedContainers(self):
        """Tests that reusing a container object does not corrupt cached reads."""
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "cache_isolation.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                reused_container = test_lib.TestAttributeContainer()
                reused_container.attribute = "first"
                test_store.AddAttributeContainer(reused_container)

                reused_container.attribute = "second"
                test_store.AddAttributeContainer(reused_container)

                first = test_store.GetAttributeContainerByIndex("test_container", 0)
                second = test_store.GetAttributeContainerByIndex("test_container", 1)
                self.assertEqual(first.attribute, "first")
                self.assertEqual(first.GetIdentifier().sequence_number, 1)
                self.assertEqual(second.attribute, "second")
                self.assertEqual(second.GetIdentifier().sequence_number, 2)
            finally:
                test_store.Close()

    def testReadOnlyOpenOnWALDatabase(self):
        """Tests opening a WAL-mode SQLite store in read-only mode."""
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "wal.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)
            try:
                attribute_container = test_lib.TestAttributeContainer()
                attribute_container.attribute = "wal_value"
                test_store.AddAttributeContainer(attribute_container)
            finally:
                test_store.Close()

            connection = sqlite3.connect(test_path)
            try:
                connection.execute("PRAGMA journal_mode=WAL")
                connection.commit()
            finally:
                connection.close()

            read_only_store = sqlite_store.SQLiteAttributeContainerStore()
            read_only_store.Open(path=test_path, read_only=True)
            try:
                container = read_only_store.GetAttributeContainerByIndex(
                    "test_container", 0
                )
                self.assertEqual(container.attribute, "wal_value")
            finally:
                read_only_store.Close()

    def testReservedKeywordColumnAndInvalidIdentifier(self):
        """Tests SQL reserved keyword columns and invalid SQL identifier rejection."""
        containers_manager.AttributeContainersManager.RegisterAttributeContainer(
            _TestReservedKeywordContainer
        )
        try:
            with tempfile.TemporaryDirectory(
                ignore_cleanup_errors=True
            ) as temp_directory:
                test_path = os.path.join(temp_directory, "reserved.sqlite")
                test_store = sqlite_store.SQLiteAttributeContainerStore()
                test_store.Open(path=test_path, read_only=False)

                try:
                    container = _TestReservedKeywordContainer(group="admins")
                    test_store.AddAttributeContainer(container)

                    matches = list(
                        test_store.GetAttributeContainers(
                            "test_reserved_keyword",
                            filter_expression='group == "admins"',
                        )
                    )
                    self.assertEqual(len(matches), 1)
                    self.assertEqual(matches[0].group, "admins")

                    matches[0].group = "operators"
                    test_store.UpdateAttributeContainer(matches[0])

                    updated = test_store.GetAttributeContainerByIndex(
                        "test_reserved_keyword", 0
                    )
                    self.assertEqual(updated.group, "operators")

                    with self.assertRaises(OSError):
                        test_store._QuoteIdentifier("bad; DROP TABLE metadata")
                finally:
                    test_store.Close()
        finally:
            containers_manager.AttributeContainersManager.DeregisterAttributeContainer(
                _TestReservedKeywordContainer
            )

    def testUpdateAttributeContainer(self):
        """Tests the UpdateAttributeContainer function."""
        attribute_container = test_lib.TestAttributeContainer()

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                number_of_containers = test_store.GetNumberOfAttributeContainers(
                    attribute_container.CONTAINER_TYPE
                )
                self.assertEqual(number_of_containers, 0)

                test_store.AddAttributeContainer(attribute_container)

                number_of_containers = test_store.GetNumberOfAttributeContainers(
                    attribute_container.CONTAINER_TYPE
                )
                self.assertEqual(number_of_containers, 1)

                test_store.UpdateAttributeContainer(attribute_container)

                number_of_containers = test_store.GetNumberOfAttributeContainers(
                    attribute_container.CONTAINER_TYPE
                )
                self.assertEqual(number_of_containers, 1)

                wrong_type_container = test_lib.TestAttributeContainer()
                wrong_type_container.SetIdentifier(
                    containers_interface.AttributeContainerIdentifier(
                        name="other_container", sequence_number=1
                    )
                )
                with self.assertRaises(OSError):
                    test_store.UpdateAttributeContainer(wrong_type_container)

            finally:
                test_store.Close()

    def testUpdateNonexistentContainerRaises(self):
        """Tests that updating an unstored container raises OSError."""
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                stored = test_lib.TestAttributeContainer()
                stored.attribute = "stored"
                test_store.AddAttributeContainer(stored)

                unstored = test_lib.TestAttributeContainer()
                unstored.attribute = "phantom"
                with self.assertRaises(OSError):
                    test_store.UpdateAttributeContainer(unstored)

                self.assertIsNone(
                    test_store.GetAttributeContainerByIdentifier(
                        "test_container", unstored.GetIdentifier()
                    )
                )
            finally:
                test_store.Close()

    def testUpdateRefreshesReadCache(self):
        """Tests that UpdateAttributeContainer refreshes the read cache."""
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                container = test_lib.TestAttributeContainer()
                container.attribute = "old"
                test_store.AddAttributeContainer(container)

                fetched = list(test_store.GetAttributeContainers("test_container"))[0]
                fetched.attribute = "new"
                test_store.UpdateAttributeContainer(fetched)

                cached = test_store.GetAttributeContainerByIndex("test_container", 0)
                self.assertEqual(cached.attribute, "new")

            finally:
                test_store.Close()

    def testVersionCompatibility(self):
        """Tests the version compatibility methods."""
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            v1_storage_path = os.path.join(temp_directory, "v20220716.sqlite")
            v1_test_store = _TestSQLiteAttributeContainerStoreV20220716()
            v1_test_store.Open(path=v1_storage_path, read_only=False)
            v1_test_store.Close()

            v2_test_store_read_write = _TestSQLiteAttributeContainerStoreV20221023()

            with self.assertRaises(OSError):
                v2_test_store_read_write.Open(path=v1_storage_path, read_only=False)

            self.assertFalse(v2_test_store_read_write._is_open)

            v2_test_store_read_only = _TestSQLiteAttributeContainerStoreV20221023()
            v2_test_store_read_only.Open(path=v1_storage_path, read_only=True)
            v2_test_store_read_only.Close()

            upgraded_store = _TestSQLiteAttributeContainerStoreUpgrade()
            upgraded_store.Open(path=v1_storage_path, read_only=False)
            try:
                self.assertEqual(upgraded_store.format_version, 20230312)
                metadata_values = upgraded_store._ReadMetadata()
                self.assertEqual(metadata_values["format_version"], "20230312")
            finally:
                upgraded_store.Close()

    def testWriteCacheBatchFlushAndStorageProfiler(self):
        """Tests batch flushing beyond _MAXIMUM_WRITE_CACHE_SIZE and profiling."""
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "batch.sqlite")
            profiler = profilers.StorageProfiler("batch", temp_directory)
            profiler.Start()

            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.SetStorageProfiler(profiler)
            test_store.Open(path=test_path, read_only=False)

            try:
                for index in range(55):
                    container = test_lib.TestAttributeContainer()
                    container.attribute = f"value_{index:d}"
                    test_store.AddAttributeContainer(container)

                # Flushed batches must be committed and visible before Close.
                read_only_store = sqlite_store.SQLiteAttributeContainerStore()
                read_only_store.Open(path=test_path, read_only=True)
                try:
                    self.assertGreaterEqual(
                        read_only_store.GetNumberOfAttributeContainers(
                            "test_container"
                        ),
                        49,
                    )
                finally:
                    read_only_store.Close()

                containers = list(test_store.GetAttributeContainers("test_container"))
                self.assertEqual(len(containers), 55)
                self.assertEqual(containers[0].attribute, "value_0")
                self.assertEqual(containers[54].attribute, "value_54")

            finally:
                test_store.Close()
                profiler.Stop()

            profile_path = os.path.join(temp_directory, "storage-batch.csv.gz")
            with gzip.open(profile_path, mode="rt", encoding="utf-8") as profile_file:
                lines = profile_file.readlines()

            self.assertGreater(len(lines), 1)

    def testGetExistingTableNames(self):
        """Tests the _GetExistingTableNames function."""
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "tables.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                self.assertEqual(test_store._GetExistingTableNames(), {"metadata"})

                container = test_lib.TestAttributeContainer()
                test_store.AddAttributeContainer(container)
                table_names = test_store._GetExistingTableNames()
                self.assertIn("metadata", table_names)
                self.assertIn("test_container", table_names)

                original_cursor = test_store._cursor
                failing_cursor = mock.Mock()
                failing_cursor.execute.side_effect = sqlite3.OperationalError("locked")
                test_store._cursor = failing_cursor
                try:
                    with self.assertRaises(OSError):
                        test_store._GetExistingTableNames()
                finally:
                    test_store._cursor = original_cursor
            finally:
                test_store.Close()

    def testGetExistingTableSequenceNumbers(self):
        """Tests the _GetExistingTableSequenceNumbers function."""
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "sequences.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                container = test_lib.TestAttributeContainer()
                test_store.AddAttributeContainer(container)
                test_store._Flush()

                sequence_numbers = test_store._GetExistingTableSequenceNumbers()
                self.assertEqual(sequence_numbers.get("test_container"), 1)

                original_cursor = test_store._cursor
                failing_cursor = mock.Mock()
                failing_cursor.execute.side_effect = sqlite3.OperationalError("locked")
                test_store._cursor = failing_cursor
                try:
                    with self.assertRaises(OSError):
                        test_store._GetExistingTableSequenceNumbers()
                finally:
                    test_store._cursor = original_cursor
            finally:
                test_store.Close()

    def testCachedQueriesAndAllTypesRoundTrip(self):
        """Tests cached parameterized queries and built-in/custom type round-trips."""
        manager = containers_manager.AttributeContainersManager
        schema_helper.SchemaHelper.RegisterDataType(
            "test.Pair", {"json": test_lib.TestPairJSONAttributeSerializer()}
        )
        manager.RegisterAttributeContainer(_TestAllTypesContainer)
        try:
            with tempfile.TemporaryDirectory(
                ignore_cleanup_errors=True
            ) as temp_directory:
                test_path = os.path.join(temp_directory, "all_types.sqlite")
                test_store = sqlite_store.SQLiteAttributeContainerStore()
                test_store.Open(path=test_path, read_only=False)

                try:
                    parent = containers_interface.AttributeContainerIdentifier(
                        name="test_container", sequence_number=3
                    )
                    first = _TestAllTypesContainer(
                        flag=True,
                        count=42,
                        label="alpha",
                        pair=("a", "b"),
                        parent_identifier=parent,
                        timestamp=1700000000,
                    )
                    second = _TestAllTypesContainer(
                        flag=False,
                        count=None,
                        label=None,
                        pair=None,
                        parent_identifier="test_container.9",
                        timestamp=None,
                    )
                    test_store.AddAttributeContainer(first)
                    test_store.AddAttributeContainer(second)

                    extra = test_lib.TestAttributeContainer()
                    extra.attribute = "multi_table_flush"
                    test_store.AddAttributeContainer(extra)

                    test_store._Flush()
                    test_store._attribute_container_cache.clear()

                    loaded_first = test_store.GetAttributeContainerByIndex(
                        "test_all_types", 0
                    )
                    loaded_second = test_store.GetAttributeContainerByIndex(
                        "test_all_types", 1
                    )
                    self.assertIn(
                        "test_all_types", test_store._cached_select_row_queries
                    )
                    self.assertIn(
                        "WHERE rowid = ?",
                        test_store._cached_select_row_queries["test_all_types"],
                    )

                    self.assertIs(loaded_first.flag, True)
                    self.assertEqual(loaded_first.count, 42)
                    self.assertEqual(loaded_first.label, "alpha")
                    self.assertEqual(loaded_first.pair, ("a", "b"))
                    self.assertEqual(
                        loaded_first.parent_identifier.CopyToString(),
                        "test_container.3",
                    )
                    self.assertEqual(loaded_first.timestamp, 1700000000)

                    self.assertIs(loaded_second.flag, False)
                    self.assertIsNone(loaded_second.count)
                    self.assertIsNone(loaded_second.label)
                    self.assertIsNone(loaded_second.pair)
                    self.assertEqual(
                        loaded_second.parent_identifier.CopyToString(),
                        "test_container.9",
                    )
                    self.assertIsNone(loaded_second.timestamp)

                    loaded_first.flag = False
                    loaded_first.label = "beta"
                    test_store.UpdateAttributeContainer(loaded_first)
                    self.assertIn("test_all_types", test_store._cached_update_queries)
                    self.assertIn(
                        "WHERE _identifier = ?",
                        test_store._cached_update_queries["test_all_types"],
                    )
                finally:
                    test_store.Close()

                self.assertEqual(test_store._cached_select_row_queries, {})
                self.assertEqual(test_store._cached_update_queries, {})
                self.assertEqual(test_store._existing_tables, set())

                read_only_store = sqlite_store.SQLiteAttributeContainerStore()
                read_only_store.Open(path=test_path, read_only=True)
                try:
                    containers = list(
                        read_only_store.GetAttributeContainers("test_all_types")
                    )
                    self.assertEqual(len(containers), 2)
                    self.assertIs(containers[0].flag, False)
                    self.assertEqual(containers[0].label, "beta")
                    self.assertEqual(containers[0].pair, ("a", "b"))
                    self.assertEqual(
                        containers[0].parent_identifier.CopyToString(),
                        "test_container.3",
                    )
                    self.assertEqual(
                        read_only_store.GetNumberOfAttributeContainers(
                            "test_container"
                        ),
                        1,
                    )
                finally:
                    read_only_store.Close()
        finally:
            manager.DeregisterAttributeContainer(_TestAllTypesContainer)
            schema_helper.SchemaHelper.DeregisterDataType("test.Pair")

    def testWALModeAndReadOnlyDirectoryAfterClose(self):
        """Tests WAL mode during writes and clean single-file state after Close."""
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "wal_lifecycle.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                journal_mode = test_store._connection.execute(
                    "PRAGMA journal_mode"
                ).fetchone()[0]
                self.assertEqual(journal_mode.lower(), "wal")
                self.assertTrue(test_store._is_wal_mode)

                container = test_lib.TestAttributeContainer()
                container.attribute = "durable_value"
                test_store.AddAttributeContainer(container)
            finally:
                test_store.Close()

            self.assertFalse(test_store._is_wal_mode)
            self.assertEqual(os.listdir(temp_directory), ["wal_lifecycle.sqlite"])

            # Verify the closed database opens read-only in a read-only directory.
            os.chmod(temp_directory, stat.S_IRUSR | stat.S_IXUSR)
            try:
                read_only_store = sqlite_store.SQLiteAttributeContainerStore()
                read_only_store.Open(path=test_path, read_only=True)
                try:
                    loaded = read_only_store.GetAttributeContainerByIndex(
                        "test_container", 0
                    )
                    self.assertEqual(loaded.attribute, "durable_value")
                finally:
                    read_only_store.Close()
            finally:
                os.chmod(temp_directory, stat.S_IRWXU)

    def testWALModeFallbackAndCloseWhenLocked(self):
        """Tests WAL pragma fallbacks during Open and Close."""
        real_connect = sqlite3.connect

        class _WALInterceptConnection:
            """Connection proxy that intercepts PRAGMA journal_mode=WAL."""

            def __init__(self, connection, wal_behavior):
                """Initializes a WAL-intercepting connection proxy."""
                self._connection = connection
                self._wal_behavior = wal_behavior

            def execute(self, sql, *args, **kwargs):  # pylint: disable=invalid-name
                """Executes SQL, intercepting PRAGMA journal_mode=WAL."""
                if sql == "PRAGMA journal_mode=WAL":
                    if isinstance(self._wal_behavior, Exception):
                        raise self._wal_behavior
                    cursor = mock.Mock()
                    cursor.fetchone.return_value = self._wal_behavior
                    return cursor
                return self._connection.execute(sql, *args, **kwargs)

            def __getattr__(self, name):
                """Delegates attribute access to the underlying connection."""
                return getattr(self._connection, name)

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            # When SQLite declines WAL mode (e.g. returns "delete"), Open still
            # succeeds with _is_wal_mode False.
            non_wal_path = os.path.join(temp_directory, "non_wal.sqlite")
            with mock.patch.object(
                sqlite3,
                "connect",
                side_effect=lambda *args, **kwargs: _WALInterceptConnection(
                    real_connect(*args, **kwargs), ("delete",)
                ),
            ):
                test_store = sqlite_store.SQLiteAttributeContainerStore()
                test_store.Open(path=non_wal_path, read_only=False)
                try:
                    self.assertFalse(test_store._is_wal_mode)
                finally:
                    test_store.Close()

            # When PRAGMA journal_mode=WAL raises OperationalError, Open falls
            # back cleanly with _is_wal_mode False.
            wal_error_path = os.path.join(temp_directory, "wal_error.sqlite")
            with mock.patch.object(
                sqlite3,
                "connect",
                side_effect=lambda *args, **kwargs: _WALInterceptConnection(
                    real_connect(*args, **kwargs),
                    sqlite3.OperationalError("wal unsupported"),
                ),
            ):
                test_store = sqlite_store.SQLiteAttributeContainerStore()
                test_store.Open(path=wal_error_path, read_only=False)
                try:
                    self.assertFalse(test_store._is_wal_mode)
                finally:
                    test_store.Close()

            # When another connection holds a read transaction during Close,
            # PRAGMA journal_mode=DELETE raises OperationalError and Close
            # ignores it cleanly.
            locked_path = os.path.join(temp_directory, "wal_locked.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=locked_path, read_only=False)
            reader = None
            try:
                container = test_lib.TestAttributeContainer()
                container.attribute = "locked_value"
                test_store.AddAttributeContainer(container)
                test_store._Flush()
                test_store._connection.execute("PRAGMA busy_timeout=0")

                reader = sqlite3.connect(locked_path)
                reader.execute("BEGIN")
                reader.execute("SELECT key, value FROM metadata").fetchall()

                test_store.Close()
                self.assertFalse(test_store._is_open)
                self.assertFalse(test_store._is_wal_mode)
            finally:
                if reader is not None:
                    reader.close()
                if test_store._is_open:
                    test_store.Close()


class SQLiteAttributeContainerStoreCopyTest(test_lib.BaseTestCase):
    """Tests for copying attribute containers between SQLite-based stores."""

    # pylint: disable=protected-access

    _CONTAINER_CLASSES = (
        _TestReferenceContainer,
        _TestUnsupportedTypeContainer,
        test_lib.TestAttributeContainer,
    )

    _CONTAINER_TYPES = ["test_reference", "test_container"]

    def setUp(self):
        """Sets up the needed objects used throughout the test."""
        for container_class in self._CONTAINER_CLASSES:
            containers_manager.AttributeContainersManager.RegisterAttributeContainer(
                container_class
            )

        # pylint: disable=consider-using-with
        self._temp_directory = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self._source_path = os.path.join(self._temp_directory.name, "source.sqlite")
        self._target_path = os.path.join(self._temp_directory.name, "target.sqlite")

    def tearDown(self):
        """Cleans up the needed objects used throughout the test."""
        self._temp_directory.cleanup()

        for container_class in self._CONTAINER_CLASSES:
            containers_manager.AttributeContainersManager.DeregisterAttributeContainer(
                container_class
            )

    def _AddContainers(self, test_store, prefix, number_of_containers):
        """Adds attribute containers and references to them in reverse order.

        Args:
          test_store (SQLiteAttributeContainerStore): store.
          prefix (str): prefix of the attribute values.
          number_of_containers (int): number of attribute containers per type.
        """
        identifiers = []
        for index in range(number_of_containers):
            container = test_lib.TestAttributeContainer()
            container.attribute = f"{prefix:s}{index:d}"
            test_store.AddAttributeContainer(container)
            identifiers.append((container.attribute, container.GetIdentifier()))

        for attribute, identifier in reversed(identifiers):
            container = _TestReferenceContainer(attribute, identifier)
            test_store.AddAttributeContainer(container)

    def _CreateStore(self, path, prefix, number_of_containers):
        """Creates a closed store.

        Args:
          path (str): path of the store.
          prefix (str): prefix of the attribute values.
          number_of_containers (int): number of attribute containers per type.
        """
        test_store = sqlite_store.SQLiteAttributeContainerStore()
        test_store.Open(path=path, read_only=False)
        try:
            self._AddContainers(test_store, prefix, number_of_containers)
        finally:
            test_store.Close()

    def _ExecuteSQL(self, path, *queries):
        """Changes a store that is closed.

        Args:
          path (str): path of the store.
          queries (tuple[str, ...]): SQL queries.
        """
        connection = sqlite3.connect(path)
        try:
            for query in queries:
                connection.execute(query)
            connection.commit()
        finally:
            connection.close()

    def _ReadRows(self, path):
        """Reads all tables, using another connection.

        Args:
          path (str): path of the store.

        Returns:
          dict[str, list[tuple[object, ...]]]: rows per table.
        """
        connection = sqlite3.connect(path)
        try:
            cursor = connection.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            )
            return {
                name: sorted(connection.execute(f"SELECT * FROM {name:s}"))
                for name, in cursor.fetchall()
            }
        finally:
            connection.close()

    def _CheckReferences(self, test_store, expected_attributes):
        """Checks that references resolve to the matching attribute container.

        Args:
          test_store (SQLiteAttributeContainerStore): store.
          expected_attributes (list[str]): expected attributes of the references.
        """
        references = list(test_store.GetAttributeContainers("test_reference"))
        self.assertEqual(
            [reference.attribute for reference in references], expected_attributes
        )
        self.assertEqual(
            test_store.GetNumberOfAttributeContainers("test_reference"),
            len(expected_attributes),
        )
        for reference in references:
            container = test_store.GetAttributeContainerByIdentifier(
                "test_container", reference.parent_identifier
            )
            self.assertEqual(container.attribute, reference.attribute)

    def _CheckCopyRaises(
        self,
        expected_message,
        container_types=None,
        store_class=sqlite_store.SQLiteAttributeContainerStore,
    ):
        """Checks that a failing copy leaves the target store as it was.

        Args:
          expected_message (str): regular expression of the expected error.
          container_types (Optional[list[str]]): attribute container types.
          store_class (Optional[type]): class of the target store.
        """
        source_store = sqlite_store.SQLiteAttributeContainerStore()
        source_store.Open(path=self._source_path)
        try:
            target_store = store_class()
            target_store.Open(path=self._target_path, read_only=False)
            try:
                rows = self._ReadRows(self._target_path)
                numbers = dict(target_store._attribute_container_sequence_numbers)

                with self.assertRaisesRegex(OSError, expected_message):
                    target_store.CopyAttributeContainers(
                        source_store, container_types or self._CONTAINER_TYPES
                    )

                self.assertFalse(target_store._connection.in_transaction)
                self.assertEqual(self._ReadRows(self._target_path), rows)
                self.assertEqual(
                    dict(target_store._attribute_container_sequence_numbers), numbers
                )
                # The store must remain usable.
                number_of_containers = target_store.GetNumberOfAttributeContainers(
                    "test_container"
                )
                container = test_lib.TestAttributeContainer()
                container.attribute = "after"
                target_store.AddAttributeContainer(container)

                identifier = container.GetIdentifier()
                self.assertEqual(identifier.sequence_number, number_of_containers + 1)

                containers = list(target_store.GetAttributeContainers("test_container"))
                self.assertEqual(len(containers), number_of_containers + 1)
                self.assertEqual(containers[-1].attribute, "after")
            finally:
                target_store.Close()
        finally:
            source_store.Close()

    def testCopyAttributeContainers(self):
        """Tests the CopyAttributeContainers function on a new store."""
        self._CreateStore(self._source_path, "s", 3)

        source_store = sqlite_store.SQLiteAttributeContainerStore()
        source_store.Open(path=self._source_path)
        target_store = sqlite_store.SQLiteAttributeContainerStore()
        target_store.Open(path=self._target_path, read_only=False)
        try:
            target_store.CopyAttributeContainers(source_store, self._CONTAINER_TYPES)
            self._CheckReferences(target_store, ["s2", "s1", "s0"])

            # The copy must be committed.
            source_rows = self._ReadRows(self._source_path)
            self.assertEqual(self._ReadRows(self._target_path), source_rows)
        finally:
            target_store.Close()
            source_store.Close()

    def testCopyAttributeContainersWithAllTypes(self):
        """Tests copying values of all data types."""
        manager = containers_manager.AttributeContainersManager
        schema_helper.SchemaHelper.RegisterDataType(
            "test.Pair", {"json": test_lib.TestPairJSONAttributeSerializer()}
        )
        manager.RegisterAttributeContainer(_TestAllTypesContainer)
        try:
            self._CreateStore(self._target_path, "t", 2)

            source_store = sqlite_store.SQLiteAttributeContainerStore()
            source_store.Open(path=self._source_path, read_only=False)
            target_store = sqlite_store.SQLiteAttributeContainerStore()
            target_store.Open(path=self._target_path, read_only=False)
            try:
                parent = test_lib.TestAttributeContainer()
                parent.attribute = "parent"
                source_store.AddAttributeContainer(parent)

                container = _TestAllTypesContainer(
                    flag=True,
                    count=5,
                    label="label",
                    pair=("a", "b"),
                    parent_identifier=parent.GetIdentifier(),
                    timestamp=1234567890123456,
                )
                source_store.AddAttributeContainer(container)
                source_store.AddAttributeContainer(_TestAllTypesContainer(flag=False))

                target_store.CopyAttributeContainers(
                    source_store, ["test_all_types", "test_container"]
                )
                containers = list(target_store.GetAttributeContainers("test_all_types"))
                self.assertEqual(len(containers), 2)

                first = containers[0]
                second = containers[1]

                self.assertIs(first.flag, True)
                self.assertEqual(first.count, 5)
                self.assertEqual(first.label, "label")
                self.assertEqual(first.pair, ("a", "b"))
                self.assertEqual(first.timestamp, 1234567890123456)
                self.assertEqual(
                    first.parent_identifier.CopyToString(), "test_container.3"
                )

                self.assertIs(second.flag, False)
                for name in (
                    "count",
                    "label",
                    "pair",
                    "parent_identifier",
                    "timestamp",
                ):
                    self.assertIsNone(getattr(second, name))
            finally:
                target_store.Close()
                source_store.Close()
        finally:
            manager.DeregisterAttributeContainer(_TestAllTypesContainer)
            schema_helper.SchemaHelper.DeregisterDataType("test.Pair")

    def testCopyAttributeContainersWithCaches(self):
        """Tests copying with containers in the target and in the caches."""
        # Use more attribute containers than fit in the write cache.
        number_of_containers = 60
        self._CreateStore(self._target_path, "t", 2)

        source_store = sqlite_store.SQLiteAttributeContainerStore()
        source_store.Open(path=self._source_path, read_only=False)
        target_store = sqlite_store.SQLiteAttributeContainerStore()
        target_store.Open(path=self._target_path, read_only=False)
        try:
            self._AddContainers(source_store, "s", number_of_containers)
            self.assertGreater(len(source_store._write_cache["test_container"]), 1)

            self._AddContainers(target_store, "w", 3)
            self.assertEqual(len(target_store._write_cache["test_container"]), 4)

            # Add an attribute container to the read cache.
            container = target_store.GetAttributeContainerByIndex("test_container", 1)
            self.assertEqual(container.attribute, "t1")

            expected_attributes = ["t1", "t0", "w2", "w1", "w0"]
            copied_attributes = [
                f"s{index:d}" for index in reversed(range(number_of_containers))
            ]
            for _ in range(2):
                target_store.CopyAttributeContainers(
                    source_store, self._CONTAINER_TYPES
                )
                expected_attributes.extend(copied_attributes)

            self._CheckReferences(target_store, expected_attributes)

            self._AddContainers(target_store, "a", 2)
            expected_attributes.extend(["a1", "a0"])
            self._CheckReferences(target_store, expected_attributes)

            container = target_store.GetAttributeContainerByIndex("test_container", 1)
            self.assertEqual(container.attribute, "t1")
        finally:
            target_store.Close()
            source_store.Close()

        target_store = sqlite_store.SQLiteAttributeContainerStore()
        target_store.Open(path=self._target_path)
        try:
            self._CheckReferences(target_store, expected_attributes)
        finally:
            target_store.Close()

    def testCopyAttributeContainersWithContainerTypes(self):
        """Tests copying with repeated and missing attribute container types."""
        self._CreateStore(self._source_path, "s", 2)
        self._ExecuteSQL(self._source_path, "DROP TABLE test_reference")

        source_store = sqlite_store.SQLiteAttributeContainerStore()
        source_store.Open(path=self._source_path)
        target_store = sqlite_store.SQLiteAttributeContainerStore()
        target_store.Open(path=self._target_path, read_only=False)
        try:
            target_store.CopyAttributeContainers(
                source_store, ["test_container", "test_reference", "Test_Container"]
            )
            number_of_containers = target_store.GetNumberOfAttributeContainers(
                "test_container"
            )
            self.assertEqual(number_of_containers, 2)
            self.assertFalse(target_store.HasAttributeContainers("test_reference"))

            # The table is created when the first attribute container is added.
            container = _TestReferenceContainer("first")
            target_store.AddAttributeContainer(container)
            containers = list(target_store.GetAttributeContainers("test_reference"))
            self.assertEqual(len(containers), 1)
        finally:
            target_store.Close()
            source_store.Close()

    def testCopyAttributeContainersWithManyRows(self):
        """Tests that copying does not read all rows in memory."""
        number_of_rows = 2000
        attribute_size = 10000

        self._CreateStore(self._target_path, "t", 1)
        self._CreateStore(self._source_path, "s", 1)
        self._ExecuteSQL(
            self._source_path,
            f"WITH RECURSIVE numbers(number) AS (SELECT 2 UNION ALL SELECT number + 1 "
            f"FROM numbers WHERE number < {number_of_rows:d}) INSERT INTO "
            f"test_reference (attribute, parent_identifier) SELECT "
            f"printf('%.*c', {attribute_size:d}, 'x'), 'test_container.1' FROM numbers",
        )

        source_store = sqlite_store.SQLiteAttributeContainerStore()
        source_store.Open(path=self._source_path)
        target_store = sqlite_store.SQLiteAttributeContainerStore()
        target_store.Open(path=self._target_path, read_only=False)
        try:
            tracemalloc.start()
            try:
                target_store.CopyAttributeContainers(
                    source_store, self._CONTAINER_TYPES
                )
                _, peak_size = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()

            self.assertLess(peak_size, number_of_rows * attribute_size // 10)
            self.assertEqual(
                target_store.GetNumberOfAttributeContainers("test_reference"),
                number_of_rows + 1,
            )
            container = target_store.GetAttributeContainerByIndex(
                "test_reference", number_of_rows
            )
            self.assertEqual(len(container.attribute), attribute_size)
            self.assertEqual(
                container.parent_identifier.CopyToString(), "test_container.2"
            )
        finally:
            target_store.Close()
            source_store.Close()

    def testCopyAttributeContainersWithNullReference(self):
        """Tests copying an attribute container without a reference."""
        self._CreateStore(self._target_path, "t", 1)
        self._CreateStore(self._source_path, "s", 1)
        self._ExecuteSQL(
            self._source_path, "UPDATE test_reference SET parent_identifier = NULL"
        )
        source_store = sqlite_store.SQLiteAttributeContainerStore()
        source_store.Open(path=self._source_path)
        target_store = sqlite_store.SQLiteAttributeContainerStore()
        target_store.Open(path=self._target_path, read_only=False)
        try:
            target_store.CopyAttributeContainers(source_store, ["test_reference"])

            containers = list(target_store.GetAttributeContainers("test_reference"))
            self.assertEqual(len(containers), 2)
            self.assertEqual(containers[1].attribute, "s0")
            self.assertIsNone(containers[1].parent_identifier)
        finally:
            target_store.Close()
            source_store.Close()

    def testCopyAttributeContainersWithStorageProfiler(self):
        """Tests copying with a storage profiler."""
        self._CreateStore(self._source_path, "s", 1)

        profiler = profilers.StorageProfiler("copy", self._temp_directory.name)
        profiler.Start()

        source_store = sqlite_store.SQLiteAttributeContainerStore()
        source_store.Open(path=self._source_path)
        target_store = sqlite_store.SQLiteAttributeContainerStore()
        target_store.SetStorageProfiler(profiler)
        target_store.Open(path=self._target_path, read_only=False)
        try:
            target_store.CopyAttributeContainers(source_store, self._CONTAINER_TYPES)
        finally:
            target_store.Close()
            source_store.Close()
            profiler.Stop()

        profile_path = os.path.join(self._temp_directory.name, "storage-copy.csv.gz")
        with gzip.open(profile_path, mode="rt", encoding="utf-8") as profile_file:
            lines = [line for line in profile_file if "copy_containers" in line]

        self.assertEqual(len(lines), 2)

    def testCopyAttributeContainersWithUnsupportedDataType(self):
        """Tests copying values that the schema helper does not support."""
        create_table_query = (
            "CREATE TABLE test_unsupported (_identifier INTEGER PRIMARY KEY "
            "AUTOINCREMENT, bad_attribute TEXT)"
        )
        self._CreateStore(self._target_path, "t", 1)
        self._CreateStore(self._source_path, "s", 1)
        self._ExecuteSQL(
            self._source_path,
            create_table_query,
            "INSERT INTO test_unsupported (bad_attribute) VALUES "
            "('<test_container.1>')",
        )
        container_types = ["test_unsupported", "test_container"]
        self._CheckCopyRaises(
            "unsupported data type: unsupported.Type", container_types=container_types
        )

        # A store that supports the data type can map the identifiers.
        source_store = sqlite_store.SQLiteAttributeContainerStore()
        source_store.Open(path=self._source_path)
        target_store = _TestSQLiteAttributeContainerStoreMapsValues()
        target_store.Open(path=self._target_path, read_only=False)
        try:
            target_store.CopyAttributeContainers(source_store, container_types)
        finally:
            target_store.Close()
            source_store.Close()

        rows = self._ReadRows(self._target_path)
        self.assertEqual(rows["test_unsupported"], [(1, "<test_container.3>")])
        self.assertEqual(rows["test_container"][2], (3, "s0"))

    def testCopyAttributeContainersRaisesOnDifferentFormat(self):
        """Tests that copying from a store with a different format raises."""
        self._CreateStore(self._target_path, "t", 2)
        self._CreateStore(self._source_path, "s", 2)

        # A store can define additional metadata, such as a compression format.
        self._ExecuteSQL(
            self._source_path,
            "INSERT INTO metadata (key, value) VALUES ('compression_format', 'zlib')",
        )
        self._CheckCopyRaises("different format")

    def testCopyAttributeContainersRaisesOnDifferentSchema(self):
        """Tests that copying from a store with a different schema raises."""
        self._CreateStore(self._target_path, "t", 2)
        self._CreateStore(self._source_path, "s", 2)
        self._ExecuteSQL(
            self._source_path, "ALTER TABLE test_reference ADD COLUMN extra TEXT"
        )
        # The attribute containers that were copied first must be removed.
        container_types = ["test_container", "test_reference"]
        self._CheckCopyRaises("different schema", container_types=container_types)

        # The tables are equal but do not match the schema.
        self._ExecuteSQL(
            self._target_path, "ALTER TABLE test_reference ADD COLUMN extra TEXT"
        )
        self._CheckCopyRaises("different schema", container_types=container_types)

    def testCopyAttributeContainersRaisesOnMissingRows(self):
        """Tests that copying raises if rows are missing."""
        self._CreateStore(self._target_path, "t", 2)

        for sequence_number in (1, 2, 3):
            with self.subTest(sequence_number=sequence_number):
                self._CreateStore(self._source_path, "s", 3)
                self._ExecuteSQL(
                    self._source_path,
                    f"DELETE FROM test_container WHERE _identifier = "
                    f"{sequence_number:d}",
                )
                self._CheckCopyRaises("missing rows")

            os.remove(self._source_path)

        # The number of rows matches but the sequence numbers do not.
        self._CreateStore(self._source_path, "s", 3)
        self._ExecuteSQL(
            self._source_path,
            "UPDATE test_container SET _identifier = 0 WHERE _identifier = 2",
        )
        self._CheckCopyRaises("missing rows")

    def testCopyAttributeContainersRaisesOnNumberOfRows(self):
        """Tests that copying raises if a row is lost while copying."""
        self._CreateStore(self._target_path, "t", 2)
        self._CreateStore(self._source_path, "s", 2)
        self._CheckCopyRaises(
            "expected: 2, copied: 1",
            store_class=_TestSQLiteAttributeContainerStoreLosesRow,
        )

    def testCopyAttributeContainersRaisesOnQueryError(self):
        """Tests that copying raises if another store wrote to the same file."""
        self._CreateStore(self._target_path, "t", 2)
        self._CreateStore(self._source_path, "s", 2)

        source_store = sqlite_store.SQLiteAttributeContainerStore()
        source_store.Open(path=self._source_path)
        target_store = sqlite_store.SQLiteAttributeContainerStore()
        target_store.Open(path=self._target_path, read_only=False)
        try:
            self._ExecuteSQL(
                self._target_path,
                "INSERT INTO test_container (attribute) VALUES ('other')",
            )
            rows = self._ReadRows(self._target_path)

            with self.assertRaisesRegex(OSError, "Unable to copy"):
                target_store.CopyAttributeContainers(
                    source_store, self._CONTAINER_TYPES
                )

            self.assertEqual(self._ReadRows(self._target_path), rows)
        finally:
            target_store.Close()
            source_store.Close()

    def testCopyAttributeContainersRaisesOnReference(self):
        """Tests that copying raises if a reference does not resolve."""
        # The target contains the attribute containers that would be linked wrongly.
        self._CreateStore(self._target_path, "t", 9)
        self._CreateStore(self._source_path, "s", 2)

        self._CheckCopyRaises("Unable to map", container_types=["test_reference"])

        for value in (
            "'test_container.0'",
            "'test_container.3'",
            "'test_container.-1'",
            "'test_container.1.1'",
            "'test_container'",
            "'other.1'",
            "''",
            "x'00'",
        ):
            with self.subTest(value=value):
                self._ExecuteSQL(
                    self._source_path,
                    f"UPDATE test_reference SET parent_identifier = {value:s} "
                    f"WHERE _identifier = 2",
                )
                self._CheckCopyRaises("Unable to map")

    def testCopyAttributeContainersRaisesOnReferenceInNewStore(self):
        """Tests that a table created by a failing copy is removed."""
        self._CreateStore(self._target_path, "t", 0)
        self._CreateStore(self._source_path, "s", 2)
        self._ExecuteSQL(
            self._source_path,
            "UPDATE test_reference SET parent_identifier = 'test_container.3'",
        )
        self._CheckCopyRaises(
            "Unable to map", container_types=["test_container", "test_reference"]
        )

    def testCopyAttributeContainersRaisesOnStore(self):
        """Tests that copying raises if a store cannot be used."""
        self._CreateStore(self._target_path, "t", 1)
        self._CreateStore(self._source_path, "s", 1)

        source_store = sqlite_store.SQLiteAttributeContainerStore()
        target_store = sqlite_store.SQLiteAttributeContainerStore()

        with self.assertRaisesRegex(OSError, "write to closed"):
            target_store.CopyAttributeContainers(source_store, self._CONTAINER_TYPES)

        target_store.Open(path=self._target_path)
        try:
            with self.assertRaisesRegex(OSError, "write to read-only"):
                target_store.CopyAttributeContainers(
                    source_store, self._CONTAINER_TYPES
                )
        finally:
            target_store.Close()

        target_store.Open(path=self._target_path, read_only=False)
        try:
            with self.assertRaisesRegex(OSError, "read from closed"):
                target_store.CopyAttributeContainers(
                    source_store, self._CONTAINER_TYPES
                )

            for unsupported_store in (target_store, None):
                with self.assertRaisesRegex(OSError, "Unsupported attribute container"):
                    target_store.CopyAttributeContainers(
                        unsupported_store, self._CONTAINER_TYPES
                    )

            source_store.Open(path=self._source_path)
            try:
                with self.assertRaisesRegex(OSError, "Unsupported attribute container"):
                    target_store.CopyAttributeContainers(source_store, ["bogus"])
            finally:
                source_store.Close()

            self._CheckReferences(target_store, ["t0"])
        finally:
            target_store.Close()

    def testCopyAttributeContainersRaisesWithWriteCache(self):
        """Tests that a failing copy keeps containers in the write cache."""
        self._CreateStore(self._target_path, "t", 2)
        self._CreateStore(self._source_path, "s", 2)
        self._ExecuteSQL(
            self._source_path,
            "UPDATE test_reference SET parent_identifier = 'test_container.3'",
        )
        expected_attributes = ["t1", "t0", "w2", "w1", "w0"]

        source_store = sqlite_store.SQLiteAttributeContainerStore()
        source_store.Open(path=self._source_path)
        target_store = sqlite_store.SQLiteAttributeContainerStore()
        target_store.Open(path=self._target_path, read_only=False)
        try:
            self._AddContainers(target_store, "w", 3)
            self.assertEqual(len(target_store._write_cache["test_container"]), 4)

            # The attribute containers that were copied first must be removed.
            with self.assertRaisesRegex(OSError, "Unable to map"):
                target_store.CopyAttributeContainers(
                    source_store, ["test_container", "test_reference"]
                )
            self._CheckReferences(target_store, expected_attributes)
        finally:
            target_store.Close()
            source_store.Close()

        target_store = sqlite_store.SQLiteAttributeContainerStore()
        target_store.Open(path=self._target_path)
        try:
            self._CheckReferences(target_store, expected_attributes)
            self.assertEqual(
                target_store.GetNumberOfAttributeContainers("test_container"), 5
            )
        finally:
            target_store.Close()


class SQLiteAttributeContainerStoreWithAttributeSerializerTest(test_lib.BaseTestCase):
    """Tests for the SQLite-based store with attribute serializers."""

    def setUp(self):
        """Sets up the needed objects used throughout the test."""
        containers_manager.AttributeContainersManager.RegisterAttributeContainer(
            _TestReferenceAttributeContainer
        )
        schema_helper.SchemaHelper.RegisterDataType(
            "test.Reference", {"json": _TestJSONReferenceAttributeSerializer()}
        )

    def tearDown(self):
        """Cleans up the needed objects used throughout the test."""
        schema_helper.SchemaHelper.DeregisterDataType("test.Reference")
        containers_manager.AttributeContainersManager.DeregisterAttributeContainer(
            _TestReferenceAttributeContainer
        )

    def _CreateTestContainer(self, sequence_number):
        """Creates a test attribute container.

        Args:
          sequence_number (int): sequence number of the referenced container.

        Returns:
          _TestReferenceAttributeContainer: attribute container.
        """
        attribute_container = _TestReferenceAttributeContainer()
        attribute_container.reference = (
            containers_interface.AttributeContainerIdentifier(
                name="test_container", sequence_number=sequence_number
            )
        )
        return attribute_container

    def _GetColumnValues(self, path):
        """Retrieves the type and value of the reference column of every row.

        Args:
          path (str): path of the attribute container store.

        Returns:
          list[tuple[str, object]]: SQLite type and value of the reference column.
        """
        connection = sqlite3.connect(path)
        try:
            cursor = connection.execute(
                "SELECT typeof(reference), reference FROM test_reference"
            )
            return cursor.fetchall()

        finally:
            connection.close()

    def _RegisterSQLiteAttributeSerializer(self, serializer):
        """Registers a SQLite attribute serializer of the test data type.

        Args:
          serializer (SQLiteAttributeSerializer): SQLite attribute serializer.
        """
        schema_helper.SchemaHelper.DeregisterDataType("test.Reference")
        schema_helper.SchemaHelper.RegisterDataType(
            "test.Reference",
            {
                "json": _TestJSONReferenceAttributeSerializer(),
                "sqlite": serializer,
            },
        )

    def testWriteWithInvalidStorageDataType(self):
        """Tests writing with an invalid storage data type."""
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                for value in ("", int, "INTEGER, extra TEXT", "UNIQUE"):

                    class _TestSQLiteInvalidAttributeSerializer(
                        _TestSQLiteReferenceAttributeSerializer
                    ):
                        """SQLite attribute serializer for testing purposes."""

                        STORAGE_DATA_TYPE = value

                    self._RegisterSQLiteAttributeSerializer(
                        _TestSQLiteInvalidAttributeSerializer()
                    )
                    with self.assertRaisesRegex(
                        OSError, "test_reference attribute: reference data type"
                    ):
                        test_store.AddAttributeContainer(self._CreateTestContainer(1))

            finally:
                test_store.Close()

    def testWriteWithJSONAttributeSerializer(self):
        """Tests writing with a JSON attribute serializer."""
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                test_store.AddAttributeContainer(self._CreateTestContainer(1))

            finally:
                test_store.Close()

            column_values = self._GetColumnValues(test_path)
            self.assertEqual(column_values, [("text", '"test_container.1"')])

            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path)

            try:
                container = test_store.GetAttributeContainerByIndex("test_reference", 0)
                self.assertEqual(container.reference.CopyToString(), "test_container.1")

            finally:
                test_store.Close()

    def testWriteWithTimestampStorageDataType(self):
        """Tests writing with a storage data type known by the sqlite3 module."""
        self._RegisterSQLiteAttributeSerializer(
            _TestSQLiteTimestampReferenceAttributeSerializer()
        )

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                test_store.AddAttributeContainer(self._CreateTestContainer(1))
                test_store.AddAttributeContainer(self._CreateTestContainer(2))

            finally:
                test_store.Close()

            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path)

            try:
                container = test_store.GetAttributeContainerByIndex("test_reference", 1)
                self.assertEqual(container.reference.CopyToString(), "test_container.2")

            finally:
                test_store.Close()

    def testWriteWithSQLiteAttributeSerializer(self):
        """Tests writing with a SQLite attribute serializer."""
        self._RegisterSQLiteAttributeSerializer(
            _TestSQLiteReferenceAttributeSerializer()
        )

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                test_store.AddAttributeContainer(self._CreateTestContainer(1))
                test_store.AddAttributeContainer(self._CreateTestContainer(2))

            finally:
                test_store.Close()

            column_values = self._GetColumnValues(test_path)
            self.assertEqual(column_values, [("integer", 1), ("integer", 2)])

            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path)

            try:
                containers = list(test_store.GetAttributeContainers("test_reference"))
                self.assertEqual(
                    [container.reference.CopyToString() for container in containers],
                    ["test_container.1", "test_container.2"],
                )

                containers = list(
                    test_store.GetAttributeContainers(
                        "test_reference", filter_expression="reference == 2"
                    )
                )
                self.assertEqual(len(containers), 1)
                self.assertEqual(containers[0].GetIdentifier().sequence_number, 2)

                container = test_store.GetAttributeContainerByIndex("test_reference", 1)
                self.assertEqual(container.reference.sequence_number, 2)

            finally:
                test_store.Close()

    def testAppendWithSQLiteAttributeSerializer(self):
        """Tests appending with a SQLite attribute serializer to JSON values."""
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                test_store.AddAttributeContainer(self._CreateTestContainer(1))
                test_store.AddAttributeContainer(self._CreateTestContainer(2))

            finally:
                test_store.Close()

            self._RegisterSQLiteAttributeSerializer(
                _TestSQLiteReferenceAttributeSerializer()
            )

            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                test_store.AddAttributeContainer(self._CreateTestContainer(3))

                container = test_store.GetAttributeContainerByIndex("test_reference", 1)
                self.assertEqual(container.reference.CopyToString(), "test_container.2")

                container.reference.sequence_number = 4
                test_store.UpdateAttributeContainer(container)

            finally:
                test_store.Close()

            # The column of the existing table has TEXT affinity.
            column_values = self._GetColumnValues(test_path)
            self.assertEqual(
                column_values,
                [("text", '"test_container.1"'), ("text", "4"), ("text", "3")],
            )

            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path)

            try:
                containers = list(test_store.GetAttributeContainers("test_reference"))
                self.assertEqual(
                    [container.reference.CopyToString() for container in containers],
                    ["test_container.1", "test_container.4", "test_container.3"],
                )

                containers = list(
                    test_store.GetAttributeContainers(
                        "test_reference", filter_expression="reference == 3"
                    )
                )
                self.assertEqual(len(containers), 1)
                self.assertEqual(containers[0].GetIdentifier().sequence_number, 3)

            finally:
                test_store.Close()


if __name__ == "__main__":
    unittest.main()
