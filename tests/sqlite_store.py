#!/usr/bin/env python3
"""Tests for the SQLite-based attribute container store."""

import ast
import gzip
import os
import sqlite3
import unittest

from acstore import interface
from acstore import profilers
from acstore import sqlite_store
from acstore.containers import interface as containers_interface
from acstore.containers import manager as containers_manager
from acstore.helpers import schema as schema_helper

from tests import test_lib


class _TestJSONAttributeSerializer(interface.AttributeSerializer):
    """JSON attribute serializer for testing purposes."""

    def DeserializeValue(self, value):
        """Deserializes a value.

        Args:
          value (dict[str, str]): serialized value.

        Returns:
          tuple[str, str]: runtime value.
        """
        return (value["first"], value["second"])

    def SerializeValue(self, value):
        """Serializes a value.

        Args:
          value (tuple[str, str]): runtime value.

        Returns:
          dict[str, str]: serialized value.
        """
        return {"first": value[0], "second": value[1]}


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


class _TestUnsupportedTypeContainer(containers_interface.AttributeContainer):
    """Attribute container with an unsupported schema type for testing."""

    CONTAINER_TYPE = "test_unsupported"

    SCHEMA = {"bad_attr": "unsupported.Type"}

    def __init__(self):
        """Initializes a test attribute container."""
        super().__init__()
        self.bad_attr = "value"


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


class PythonAST2SQLHelperTest(test_lib.BaseTestCase):
    """Tests for the Python AST to SQL helper."""

    def testConvertNode(self):
        """Tests the ConvertNode function."""
        ast_to_sql_helper = sqlite_store.PythonAST2SQLHelper()

        expression_ast = ast.parse("attribute == -5", mode="eval")
        sql_expression = ast_to_sql_helper.ConvertNode(expression_ast.body)
        self.assertEqual(sql_expression, "attribute = -5")

        expression_ast = ast.parse("attribute == -1.5", mode="eval")
        sql_expression = ast_to_sql_helper.ConvertNode(expression_ast.body)
        self.assertEqual(sql_expression, "attribute = -1.5")

        expression_ast = ast.parse("attribute == +5", mode="eval")
        sql_expression = ast_to_sql_helper.ConvertNode(expression_ast.body)
        self.assertEqual(sql_expression, "attribute = 5")

        expression_ast = ast.parse(
            'attribute == "value" and message_identifier == -5', mode="eval"
        )
        sql_expression = ast_to_sql_helper.ConvertNode(expression_ast.body)
        self.assertEqual(
            sql_expression, "(attribute = 'value' AND message_identifier = -5)"
        )

        parameters = []
        sql_expression = ast_to_sql_helper.ConvertNode(
            expression_ast.body, parameters=parameters
        )
        self.assertEqual(sql_expression, "(attribute = ? AND message_identifier = ?)")
        self.assertEqual(parameters, ["value", -5])

        expression_ast = ast.parse(
            "(first == 1 or second == 2) and third == 3", mode="eval"
        )
        sql_expression = ast_to_sql_helper.ConvertNode(expression_ast.body)
        self.assertEqual(sql_expression, "((first = 1 OR second = 2) AND third = 3)")

        expression_ast = ast.parse('attribute == "a\'b\\"c"', mode="eval")
        sql_expression = ast_to_sql_helper.ConvertNode(expression_ast.body)
        self.assertEqual(sql_expression, "attribute = 'a''b\"c'")

        expression_ast = ast.parse("attribute == -other", mode="eval")
        with self.assertRaises(TypeError):
            ast_to_sql_helper.ConvertNode(expression_ast.body)

        expression_ast = ast.parse("attribute == (not 5)", mode="eval")
        with self.assertRaises(TypeError):
            ast_to_sql_helper.ConvertNode(expression_ast.body)

        expression_ast = ast.parse("attribute == True", mode="eval")
        sql_expression = ast_to_sql_helper.ConvertNode(expression_ast.body)
        self.assertEqual(sql_expression, "attribute = 1")

        expression_ast = ast.parse("attribute == None", mode="eval")
        with self.assertRaises(TypeError):
            ast_to_sql_helper.ConvertNode(expression_ast.body)

        expression_ast = ast.parse("1 == 1 == 1", mode="eval")
        with self.assertRaises(TypeError):
            ast_to_sql_helper.ConvertNode(expression_ast.body)

        expression_ast = ast.parse("attribute < 5", mode="eval")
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
            "test.Pair", {"json": _TestJSONAttributeSerializer()}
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
            "test.Pair", {"json": _TestJSONAttributeSerializer()}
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
        with test_lib.TempDirectory():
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
                test_store._CheckStorageMetadata(
                    metadata_values, check_readable_only=True
                )

            metadata_values["format_version"] = f"{test_store._FORMAT_VERSION + 1:d}"
            with self.assertRaises(OSError):
                test_store._CheckStorageMetadata(metadata_values)

            with self.assertRaises(OSError):
                test_store._CheckStorageMetadata({"serialization_format": "json"})

            metadata_values["format_version"] = f"{test_store._FORMAT_VERSION:d}"
            metadata_values["serialization_format"] = "bogus"
            with self.assertRaises(OSError):
                test_store._CheckStorageMetadata(metadata_values)

            metadata_values["serialization_format"] = "json"

    def testCreateAttributeContainerTable(self):
        """Tests the _CreateAttributeContainerTable function."""
        attribute_container = test_lib.TestAttributeContainer()

        with test_lib.TempDirectory() as temp_directory:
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
                    "test_unsupported", ["bad_attr"], ("value",), 0
                )
        finally:
            containers_manager.AttributeContainersManager.DeregisterAttributeContainer(
                _TestUnsupportedTypeContainer
            )

    # TODO: add tests for _Flush
    # TODO: add tests for _FlushWriteCache

    def testGetAttributeContainersWithFilter(self):
        """Tests the _GetAttributeContainersWithFilter function."""
        attribute_container = test_lib.TestAttributeContainer()
        attribute_container.attribute = "8f0bf95a7959baad9666b21a7feed79d"

        column_names = ["attribute"]

        with test_lib.TempDirectory() as temp_directory:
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

        with test_lib.TempDirectory() as temp_directory:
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
        with test_lib.TempDirectory() as temp_directory:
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

        with test_lib.TempDirectory() as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.sqlite")
            test_store.Open(path=test_path, read_only=False)
            test_store.Close()

            test_store.Open(path=test_path, read_only=True)
            try:
                with self.assertRaises(OSError):
                    test_store._RaiseIfNotWritable()
            finally:
                test_store.Close()

    # TODO: add tests for _ReadAndCheckStorageMetadata
    # TODO: add tests for _ReadMetadata
    # TODO: add tests for _UpdateStorageMetadataFormatVersion

    def testWriteExistingAttributeContainer(self):
        """Tests the _WriteExistingAttributeContainer function."""
        attribute_container = test_lib.TestAttributeContainer()

        with test_lib.TempDirectory() as temp_directory:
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

                no_id_container = test_lib.TestAttributeContainer()
                no_id_container.SetIdentifier(None)
                with self.assertRaises(OSError):
                    test_store._WriteExistingAttributeContainer(no_id_container)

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

    def testMetadataErrorsAndWritableReopen(self):
        """Tests metadata error handling and reopening an existing store writable."""
        with test_lib.TempDirectory() as temp_directory:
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

    def testWriteNewAttributeContainer(self):
        """Tests the _WriteNewAttributeContainer function."""
        attribute_container = test_lib.TestAttributeContainer()

        with test_lib.TempDirectory() as temp_directory:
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

        with test_lib.TempDirectory() as temp_directory:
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

    # TODO: add tests for CheckSupportedFormat

    def testGetAttributeContainerByIdentifier(self):
        """Tests the GetAttributeContainerByIdentifier function."""
        attribute_container = test_lib.TestAttributeContainer()

        with test_lib.TempDirectory() as temp_directory:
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

    def testGetAttributeContainerByIndex(self):
        """Tests the GetAttributeContainerByIndex function."""
        attribute_container = test_lib.TestAttributeContainer()

        with test_lib.TempDirectory() as temp_directory:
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

    def testGetAttributeContainers(self):
        """Tests the GetAttributeContainers function."""
        attribute_container = test_lib.TestAttributeContainer()
        attribute_container.attribute = "8f0bf95a7959baad9666b21a7feed79d"

        with test_lib.TempDirectory() as temp_directory:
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

            finally:
                test_store.Close()

    def testGetNumberOfAttributeContainers(self):
        """Tests the GetNumberOfAttributeContainers function."""
        attribute_container = test_lib.TestAttributeContainer()

        with test_lib.TempDirectory() as temp_directory:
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

        with test_lib.TempDirectory() as temp_directory:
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

    # TODO: add tests for Open and Close

    def testUpdateAttributeContainer(self):
        """Tests the UpdateAttributeContainer function."""
        attribute_container = test_lib.TestAttributeContainer()

        with test_lib.TempDirectory() as temp_directory:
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

            finally:
                test_store.Close()

    def testVersionCompatibility(self):
        """Tests the version compatibility methods."""
        with test_lib.TempDirectory() as temp_directory:
            v1_storage_path = os.path.join(temp_directory, "v20220716.sqlite")
            v1_test_store = _TestSQLiteAttributeContainerStoreV20220716()
            v1_test_store.Open(path=v1_storage_path, read_only=False)
            v1_test_store.Close()

            v2_test_store_rw = _TestSQLiteAttributeContainerStoreV20221023()

            with self.assertRaises(OSError):
                v2_test_store_rw.Open(path=v1_storage_path, read_only=False)

            self.assertFalse(v2_test_store_rw._is_open)

            v2_test_store_ro = _TestSQLiteAttributeContainerStoreV20221023()
            v2_test_store_ro.Open(path=v1_storage_path, read_only=True)
            v2_test_store_ro.Close()

    def testFilterExpressionSafetyAndPrecedence(self):
        """Tests filter expressions with quotes, column-name strings, and grouping."""
        containers_manager.AttributeContainersManager.RegisterAttributeContainer(
            _TestMultiColumnContainer
        )
        try:
            with test_lib.TempDirectory() as temp_directory:
                test_path = os.path.join(temp_directory, "acstore.sqlite")
                test_store = sqlite_store.SQLiteAttributeContainerStore()
                test_store.Open(path=test_path, read_only=False)

                try:
                    c1 = test_lib.TestAttributeContainer()
                    c1.attribute = "plain"
                    c2 = test_lib.TestAttributeContainer()
                    c2.attribute = 'say "hi"'
                    test_store.AddAttributeContainer(c1)
                    test_store.AddAttributeContainer(c2)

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

                    # (first == 1 or second == 2) and third == 3 must respect parens.
                    test_store.AddAttributeContainer(
                        _TestMultiColumnContainer(1, 0, 99)
                    )
                    test_store.AddAttributeContainer(_TestMultiColumnContainer(1, 0, 3))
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

    def testUpdateRefreshesReadCache(self):
        """Tests that UpdateAttributeContainer refreshes the read cache."""
        with test_lib.TempDirectory() as temp_directory:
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

    def testCloseClearsCacheAndBlocksReads(self):
        """Tests that Close clears cache and blocks subsequent reads."""
        with test_lib.TempDirectory() as temp_directory:
            path1 = os.path.join(temp_directory, "store1.sqlite")
            path2 = os.path.join(temp_directory, "store2.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()

            test_store.Open(path=path1, read_only=False)
            c1 = test_lib.TestAttributeContainer()
            c1.attribute = "from_store_1"
            test_store.AddAttributeContainer(c1)
            test_store.Close()

            with self.assertRaises(OSError):
                test_store.GetAttributeContainerByIndex("test_container", 0)

            with self.assertRaises(OSError):
                test_store.GetAttributeContainers("test_container")

            test_store.Open(path=path2, read_only=False)
            try:
                c2 = test_lib.TestAttributeContainer()
                c2.attribute = "from_store_2"
                test_store.AddAttributeContainer(c2)

                cached = test_store.GetAttributeContainerByIndex("test_container", 0)
                self.assertEqual(cached.attribute, "from_store_2")
            finally:
                test_store.Close()

    def testFailedAddDoesNotShiftSequenceNumbers(self):
        """Tests that a failed AddAttributeContainer leaves IDs aligned."""
        containers_manager.AttributeContainersManager.RegisterAttributeContainer(
            _TestUnsupportedTypeContainer
        )
        try:
            with test_lib.TempDirectory() as temp_directory:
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

    def testFailedFlushWriteCachePreservesHeader(self):
        """Tests that a failed _FlushWriteCache does not mutate write_cache."""
        with test_lib.TempDirectory() as temp_directory:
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

    def testReadOnlyOpenOnWALDatabase(self):
        """Tests opening a WAL-mode SQLite store in read-only mode."""
        with test_lib.TempDirectory() as temp_directory:
            test_path = os.path.join(temp_directory, "wal.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)
            try:
                c1 = test_lib.TestAttributeContainer()
                c1.attribute = "wal_value"
                test_store.AddAttributeContainer(c1)
            finally:
                test_store.Close()

            connection = sqlite3.connect(test_path)
            try:
                connection.execute("PRAGMA journal_mode=WAL")
                connection.commit()
            finally:
                connection.close()

            ro_store = sqlite_store.SQLiteAttributeContainerStore()
            ro_store.Open(path=test_path, read_only=True)
            try:
                container = ro_store.GetAttributeContainerByIndex("test_container", 0)
                self.assertEqual(container.attribute, "wal_value")
            finally:
                ro_store.Close()

    def testCheckSupportedFormat(self):
        """Tests the CheckSupportedFormat function."""
        with test_lib.TempDirectory() as temp_directory:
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

    def testOpenAndCloseErrors(self):
        """Tests Open and Close error handling."""
        with test_lib.TempDirectory() as temp_directory:
            test_path = os.path.join(temp_directory, "open_close.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()

            with self.assertRaises(OSError):
                test_store.Close()

            with self.assertRaises(ValueError):
                test_store.Open(path=None)

            test_store.Open(path=test_path, read_only=False)
            try:
                with self.assertRaises(OSError):
                    test_store.Open(path=test_path, read_only=False)
            finally:
                test_store.Close()

    def testWriteCacheBatchFlushAndStorageProfiler(self):
        """Tests batch flushing beyond _MAXIMUM_WRITE_CACHE_SIZE and profiling."""
        with test_lib.TempDirectory() as temp_directory:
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

                containers = list(test_store.GetAttributeContainers("test_container"))
                self.assertEqual(len(containers), 55)
                self.assertEqual(containers[0].attribute, "value_0")
                self.assertEqual(containers[54].attribute, "value_54")

            finally:
                test_store.Close()
                profiler.Stop()

            profile_path = os.path.join(temp_directory, "storage-batch.csv.gz")
            with gzip.open(profile_path, "rt", encoding="utf-8") as profile_file:
                lines = profile_file.readlines()

            self.assertGreater(len(lines), 1)

    def testUpdateNonexistentContainerRaises(self):
        """Tests that updating an unstored container raises OSError."""
        with test_lib.TempDirectory() as temp_directory:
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

    def testMixedCaseContainerTypeReopen(self):
        """Tests writing and reopening a store with a mixed-case container type."""
        containers_manager.AttributeContainersManager.RegisterAttributeContainer(
            _TestMixedCaseSQLiteContainer
        )
        try:
            with test_lib.TempDirectory() as temp_directory:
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

    def testCloseReleasesConnectionOnFlushError(self):
        """Tests that Close closes the connection even when _Flush fails."""
        with test_lib.TempDirectory() as temp_directory:
            test_path = os.path.join(temp_directory, "close_err.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            test_store._write_cache["nonexistent_table"] = [["attribute"], ["value"]]
            with self.assertRaises(OSError):
                test_store.Close()

            self.assertFalse(test_store._is_open)
            self.assertIsNone(test_store._connection)

    def testGetAttributeContainerByIdentifierValidation(self):
        """Tests identifier name matching and None sequence_number handling."""
        with test_lib.TempDirectory() as temp_directory:
            test_path = os.path.join(temp_directory, "ident.sqlite")
            test_store = sqlite_store.SQLiteAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                container = test_lib.TestAttributeContainer()
                container.attribute = "value"
                test_store.AddAttributeContainer(container)

                wrong_type_id = containers_interface.AttributeContainerIdentifier(
                    name="other_container", sequence_number=1
                )
                self.assertIsNone(
                    test_store.GetAttributeContainerByIdentifier(
                        "test_container", wrong_type_id
                    )
                )

                none_seq_id = containers_interface.AttributeContainerIdentifier(
                    name="test_container", sequence_number=None
                )
                self.assertIsNone(
                    test_store.GetAttributeContainerByIdentifier(
                        "test_container", none_seq_id
                    )
                )
            finally:
                test_store.Close()


if __name__ == "__main__":
    unittest.main()
