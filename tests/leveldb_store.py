#!/usr/bin/env python3
"""Tests for the LevelDB-based attribute container store."""

import os
import tempfile
import unittest

try:
    import leveldb
    from acstore import leveldb_store
except ModuleNotFoundError:
    leveldb = None

from acstore.containers import interface as containers_interface
from acstore.containers import manager as containers_manager

from tests import test_lib


class _TestMixedCaseLevelDBContainer(containers_interface.AttributeContainer):
    """Attribute container with a mixed-case type name for LevelDB tests."""

    CONTAINER_TYPE = "TestMixedCaseLevelDB"

    SCHEMA = {"attribute": "str"}

    def __init__(self):
        """Initializes a test attribute container."""
        super().__init__()
        self.attribute = None


@unittest.skipIf(leveldb is None, "missing leveldb support")
class LevelDBAttributeContainerStoreTest(test_lib.BaseTestCase):
    """Tests for the LevelDB-based storage file object."""

    # pylint: disable=protected-access

    def setUp(self):
        """Sets up the needed objects used throughout the test."""
        containers_manager.AttributeContainersManager.RegisterAttributeContainer(
            test_lib.TestAttributeContainer
        )
        containers_manager.AttributeContainersManager.RegisterAttributeContainer(
            _TestMixedCaseLevelDBContainer
        )

    def tearDown(self):
        """Cleans up the needed objects used throughout the test."""
        containers_manager.AttributeContainersManager.DeregisterAttributeContainer(
            _TestMixedCaseLevelDBContainer
        )
        containers_manager.AttributeContainersManager.DeregisterAttributeContainer(
            test_lib.TestAttributeContainer
        )

    def testGetNumberOfAttributeContainerKeys(self):
        """Tests the _GetNumberOfAttributeContainerKeys function."""
        attribute_container = test_lib.TestAttributeContainer()
        mixed_container = _TestMixedCaseLevelDBContainer()

        with tempfile.TemporaryDirectory() as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.leveldb")
            test_store = leveldb_store.LevelDBAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                number_of_containers = test_store._GetNumberOfAttributeContainerKeys(
                    attribute_container.CONTAINER_TYPE
                )
                self.assertEqual(number_of_containers, 0)

                test_store.AddAttributeContainer(attribute_container)
                test_store.AddAttributeContainer(mixed_container)

                number_of_containers = test_store._GetNumberOfAttributeContainerKeys(
                    attribute_container.CONTAINER_TYPE
                )
                self.assertEqual(number_of_containers, 1)

                number_of_containers = test_store._GetNumberOfAttributeContainerKeys(
                    mixed_container.CONTAINER_TYPE
                )
                self.assertEqual(number_of_containers, 1)

                number_of_containers = test_store._GetNumberOfAttributeContainerKeys(
                    "bogus"
                )
                self.assertEqual(number_of_containers, 0)

            finally:
                test_store.Close()

    def testRaiseIfNotReadable(self):
        """Tests the _RaiseIfNotReadable function."""
        test_store = leveldb_store.LevelDBAttributeContainerStore()

        with self.assertRaises(OSError):
            test_store._RaiseIfNotReadable()

    def testRaiseIfNotWritable(self):
        """Tests the _RaiseIfNotWritable function."""
        test_store = leveldb_store.LevelDBAttributeContainerStore()

        with self.assertRaises(OSError):
            test_store._RaiseIfNotWritable()

        with tempfile.TemporaryDirectory() as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.leveldb")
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

        with tempfile.TemporaryDirectory() as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.leveldb")
            test_store = leveldb_store.LevelDBAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                number_of_containers = test_store._GetNumberOfAttributeContainerKeys(
                    attribute_container.CONTAINER_TYPE
                )
                self.assertEqual(number_of_containers, 0)

                with self.assertRaises(OSError):
                    test_store._WriteExistingAttributeContainer(attribute_container)

                test_store._WriteNewAttributeContainer(attribute_container)

                number_of_containers = test_store._GetNumberOfAttributeContainerKeys(
                    attribute_container.CONTAINER_TYPE
                )
                self.assertEqual(number_of_containers, 1)

                attribute_container.attribute = "updated"
                test_store._WriteExistingAttributeContainer(attribute_container)

                number_of_containers = test_store._GetNumberOfAttributeContainerKeys(
                    attribute_container.CONTAINER_TYPE
                )
                self.assertEqual(number_of_containers, 1)

                stored_container = test_store.GetAttributeContainerByIndex(
                    attribute_container.CONTAINER_TYPE, 0
                )
                self.assertEqual(stored_container.attribute, "updated")

                wrong_type_container = test_lib.TestAttributeContainer()
                wrong_type_container.SetIdentifier(
                    containers_interface.AttributeContainerIdentifier(
                        name="other_container", sequence_number=1
                    )
                )
                with self.assertRaises(OSError):
                    test_store._WriteExistingAttributeContainer(wrong_type_container)

            finally:
                test_store.Close()

    def testWriteNewAttributeContainer(self):
        """Tests the _WriteNewAttributeContainer function."""
        attribute_container = test_lib.TestAttributeContainer()

        with tempfile.TemporaryDirectory() as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.leveldb")
            test_store = leveldb_store.LevelDBAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                number_of_containers = test_store._GetNumberOfAttributeContainerKeys(
                    attribute_container.CONTAINER_TYPE
                )
                self.assertEqual(number_of_containers, 0)

                test_store._WriteNewAttributeContainer(attribute_container)

                number_of_containers = test_store._GetNumberOfAttributeContainerKeys(
                    attribute_container.CONTAINER_TYPE
                )
                self.assertEqual(number_of_containers, 1)

            finally:
                test_store.Close()

    def testFailedWritePreservesSequenceNumbers(self):
        """Tests that a failed write leaves sequence numbers unchanged."""
        with tempfile.TemporaryDirectory() as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.leveldb")
            test_store = leveldb_store.LevelDBAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                bad_container = test_lib.TestAttributeContainer()
                bad_container.attribute = b"not_json"
                original_identifier = bad_container.GetIdentifier()

                with self.assertRaises(TypeError):
                    test_store.AddAttributeContainer(bad_container)

                self.assertIs(bad_container.GetIdentifier(), original_identifier)
                self.assertEqual(
                    test_store.GetNumberOfAttributeContainers(
                        bad_container.CONTAINER_TYPE
                    ),
                    0,
                )

                good_container = test_lib.TestAttributeContainer()
                good_container.attribute = "valid"
                test_store.AddAttributeContainer(good_container)
                self.assertEqual(
                    good_container.GetIdentifier().CopyToString(), "test_container.1"
                )
            finally:
                test_store.Close()

            test_store.Open(path=test_path, read_only=True)
            try:
                containers = list(test_store.GetAttributeContainers("test_container"))
                self.assertEqual(len(containers), 1)
                self.assertEqual(containers[0].attribute, "valid")
            finally:
                test_store.Close()

    def testGetAttributeContainerByIdentifier(self):
        """Tests the GetAttributeContainerByIdentifier function."""
        attribute_container = test_lib.TestAttributeContainer()

        with tempfile.TemporaryDirectory() as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.leveldb")
            test_store = leveldb_store.LevelDBAttributeContainerStore()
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

                self.assertIsNone(
                    test_store.GetAttributeContainerByIdentifier(
                        attribute_container.CONTAINER_TYPE, None
                    )
                )

                wrong_type_identifier = (
                    containers_interface.AttributeContainerIdentifier(
                        name="other_container", sequence_number=1
                    )
                )
                self.assertIsNone(
                    test_store.GetAttributeContainerByIdentifier(
                        attribute_container.CONTAINER_TYPE, wrong_type_identifier
                    )
                )

            finally:
                test_store.Close()

            with self.assertRaises(OSError):
                test_store.GetAttributeContainerByIdentifier(
                    attribute_container.CONTAINER_TYPE, identifier
                )

    def testGetAttributeContainerByIndex(self):
        """Tests the GetAttributeContainerByIndex function."""
        attribute_container = test_lib.TestAttributeContainer()

        with tempfile.TemporaryDirectory() as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.leveldb")
            test_store = leveldb_store.LevelDBAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)

            try:
                container = test_store.GetAttributeContainerByIndex(
                    attribute_container.CONTAINER_TYPE, 0
                )
                self.assertIsNone(container)

                container = test_store.GetAttributeContainerByIndex(
                    attribute_container.CONTAINER_TYPE, -1
                )
                self.assertIsNone(container)

                test_store.AddAttributeContainer(attribute_container)

                container = test_store.GetAttributeContainerByIndex(
                    attribute_container.CONTAINER_TYPE, 0
                )
                self.assertIsNotNone(container)

                container = test_store.GetAttributeContainerByIndex("bogus", 0)
                self.assertIsNone(container)

            finally:
                test_store.Close()

            with self.assertRaises(OSError):
                test_store.GetAttributeContainerByIndex(
                    attribute_container.CONTAINER_TYPE, 0
                )

    def testGetAttributeContainers(self):
        """Tests the GetAttributeContainers function."""
        attribute_container = test_lib.TestAttributeContainer()
        attribute_container.attribute = "8f0bf95a7959baad9666b21a7feed79d"

        with tempfile.TemporaryDirectory() as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.leveldb")
            test_store = leveldb_store.LevelDBAttributeContainerStore()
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

                with self.assertRaises(TypeError):
                    test_store.GetAttributeContainers(
                        attribute_container.CONTAINER_TYPE,
                        filter_expression="attribute",
                    )

                for index in range(10):
                    extra_container = test_lib.TestAttributeContainer()
                    extra_container.attribute = f"value_{index:d}"
                    test_store.AddAttributeContainer(extra_container)

                containers = list(
                    test_store.GetAttributeContainers(
                        attribute_container.CONTAINER_TYPE
                    )
                )
                self.assertEqual(len(containers), 11)
                self.assertEqual(
                    [container.attribute for container in containers],
                    ["8f0bf95a7959baad9666b21a7feed79d"]
                    + [f"value_{index:d}" for index in range(10)],
                )

                mixed_container = _TestMixedCaseLevelDBContainer()
                mixed_container.attribute = "value"
                test_store.AddAttributeContainer(mixed_container)

                self.assertEqual(
                    test_store.GetNumberOfAttributeContainers("testmixedcaseleveldb"), 1
                )
                self.assertTrue(
                    test_store.HasAttributeContainers("testmixedcaseleveldb")
                )
                mixed_containers = list(
                    test_store.GetAttributeContainers(mixed_container.CONTAINER_TYPE)
                )
                self.assertEqual(len(mixed_containers), 1)
                self.assertEqual(
                    mixed_containers[0].GetIdentifier().CopyToString(),
                    "TestMixedCaseLevelDB.1",
                )

            finally:
                test_store.Close()

            with self.assertRaises(OSError):
                test_store.GetAttributeContainers(attribute_container.CONTAINER_TYPE)

    def testGetNumberOfAttributeContainers(self):
        """Tests the GetNumberOfAttributeContainers function."""
        attribute_container = test_lib.TestAttributeContainer()

        with tempfile.TemporaryDirectory() as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.leveldb")
            test_store = leveldb_store.LevelDBAttributeContainerStore()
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

            with self.assertRaises(OSError):
                test_store.GetNumberOfAttributeContainers(
                    attribute_container.CONTAINER_TYPE
                )

    def testHasAttributeContainers(self):
        """Tests the HasAttributeContainers function."""
        attribute_container = test_lib.TestAttributeContainer()

        with tempfile.TemporaryDirectory() as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.leveldb")
            test_store = leveldb_store.LevelDBAttributeContainerStore()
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

            with self.assertRaises(OSError):
                test_store.HasAttributeContainers(attribute_container.CONTAINER_TYPE)

    def testLateRegisteredContainerType(self):
        """Tests registering a container type after opening an existing store."""
        with tempfile.TemporaryDirectory() as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.leveldb")
            test_store = leveldb_store.LevelDBAttributeContainerStore()
            test_store.Open(path=test_path, read_only=False)
            try:
                first_container = _TestMixedCaseLevelDBContainer()
                first_container.attribute = "first"
                test_store.AddAttributeContainer(first_container)
            finally:
                test_store.Close()

            containers_manager.AttributeContainersManager.DeregisterAttributeContainer(
                _TestMixedCaseLevelDBContainer
            )
            reopened_store = leveldb_store.LevelDBAttributeContainerStore()
            reopened_store.Open(path=test_path, read_only=False)
            containers_manager.AttributeContainersManager.RegisterAttributeContainer(
                _TestMixedCaseLevelDBContainer
            )
            try:
                self.assertEqual(
                    reopened_store.GetNumberOfAttributeContainers(
                        _TestMixedCaseLevelDBContainer.CONTAINER_TYPE
                    ),
                    1,
                )
                self.assertTrue(
                    reopened_store.HasAttributeContainers(
                        _TestMixedCaseLevelDBContainer.CONTAINER_TYPE
                    )
                )

                second_container = _TestMixedCaseLevelDBContainer()
                second_container.attribute = "second"
                reopened_store.AddAttributeContainer(second_container)

                stored_first = reopened_store.GetAttributeContainerByIndex(
                    _TestMixedCaseLevelDBContainer.CONTAINER_TYPE, 0
                )
                stored_second = reopened_store.GetAttributeContainerByIndex(
                    _TestMixedCaseLevelDBContainer.CONTAINER_TYPE, 1
                )
                self.assertEqual(stored_first.attribute, "first")
                self.assertEqual(stored_second.attribute, "second")
            finally:
                reopened_store.Close()

    def testLevelDBErrorWrappedAsOSError(self):
        """Tests that LevelDBError from database operations raises OSError."""

        class _FailingDatabase:
            """Fake LevelDB database whose operations raise LevelDBError."""

            # pylint: disable=c-extension-no-member

            def Get(self, _key):
                """Raises LevelDBError."""
                raise leveldb.LevelDBError("read failed")

            def Put(self, key=None, value=None):
                """Raises LevelDBError."""
                del key, value
                raise leveldb.LevelDBError("write failed")

            def RangeIter(self, **unused_kwargs):
                """Raises LevelDBError."""
                raise leveldb.LevelDBError("scan failed")

        test_store = leveldb_store.LevelDBAttributeContainerStore()
        test_store._leveldb_database = _FailingDatabase()
        test_store._is_open = True
        test_store._read_only = False

        with self.assertRaises(OSError):
            test_store._GetKey(b"test_container.1")

        with self.assertRaises(OSError):
            test_store._PutKey(b"test_container.1", b"{}")

        with self.assertRaises(OSError):
            test_store._GetNumberOfAttributeContainerKeys("test_container")

        with self.assertRaises(OSError):
            test_store._HasAnyKeys()

    def testMetadataValidationAndUpgrade(self):
        """Tests metadata validation and format version upgrades."""
        with tempfile.TemporaryDirectory() as temp_directory:
            unrelated_path = os.path.join(temp_directory, "unrelated.leveldb")
            # pylint: disable=c-extension-no-member
            raw_database = leveldb.LevelDB(unrelated_path)
            raw_database.Put(b"some_key", b"some_value")
            del raw_database

            test_store = leveldb_store.LevelDBAttributeContainerStore()
            with self.assertRaises(OSError):
                test_store.Open(path=unrelated_path, read_only=True)
            self.assertFalse(test_store._is_open)

            with self.assertRaises(OSError):
                test_store.Open(path=unrelated_path, read_only=False)
            self.assertFalse(test_store._is_open)

            with self.assertRaises(OSError):
                leveldb_store.LevelDBAttributeContainerStore._CheckStorageMetadata(
                    {"format_version": "bogus", "serialization_format": "json"}
                )

            with self.assertRaises(OSError):
                leveldb_store.LevelDBAttributeContainerStore._CheckStorageMetadata(
                    {"format_version": "20200101", "serialization_format": "json"},
                    check_readable_only=False,
                )

            with self.assertRaises(OSError):
                leveldb_store.LevelDBAttributeContainerStore._CheckStorageMetadata(
                    {"format_version": "20200101", "serialization_format": "json"},
                    check_readable_only=True,
                )

            with self.assertRaises(OSError):
                leveldb_store.LevelDBAttributeContainerStore._CheckStorageMetadata(
                    {"format_version": "29990101", "serialization_format": "json"}
                )

            with self.assertRaises(OSError):
                leveldb_store.LevelDBAttributeContainerStore._CheckStorageMetadata(
                    {"format_version": "20230312", "serialization_format": "xml"}
                )

            upgrade_path = os.path.join(temp_directory, "upgrade.leveldb")
            # pylint: disable=c-extension-no-member
            raw_database = leveldb.LevelDB(upgrade_path)
            raw_database.Put(b"metadata.format_version", b"20220716")
            raw_database.Put(b"metadata.serialization_format", b"json")
            del raw_database

            class _UpgradeStore(leveldb_store.LevelDBAttributeContainerStore):
                _APPEND_COMPATIBLE_FORMAT_VERSION = 20220716
                _READ_COMPATIBLE_FORMAT_VERSION = 20220716
                _UPGRADE_COMPATIBLE_FORMAT_VERSION = 20220716

            upgraded_store = _UpgradeStore()
            upgraded_store.Open(path=upgrade_path, read_only=False)
            try:
                self.assertEqual(upgraded_store.format_version, 20230312)
                self.assertEqual(
                    upgraded_store._ReadMetadata()["format_version"], "20230312"
                )
            finally:
                upgraded_store.Close()

    def testOpenClose(self):
        """Tests the Open and Close functions."""
        attribute_container = test_lib.TestAttributeContainer()
        attribute_container.attribute = "persisted"

        with tempfile.TemporaryDirectory() as temp_directory:
            test_path = os.path.join(temp_directory, "acstore.leveldb")
            test_store = leveldb_store.LevelDBAttributeContainerStore()

            with self.assertRaises(ValueError):
                test_store.Open()

            with self.assertRaises(OSError):
                test_store.Open(path=test_path, read_only=True)

            test_store.Open(path=test_path, read_only=False)
            try:
                with self.assertRaises(OSError):
                    test_store.Open(path=test_path, read_only=False)

                test_store.AddAttributeContainer(attribute_container)
            finally:
                test_store.Close()

            with self.assertRaises(OSError):
                test_store.Close()

            test_store.Open(path=test_path, read_only=True)
            try:
                self.assertEqual(
                    test_store.GetNumberOfAttributeContainers(
                        attribute_container.CONTAINER_TYPE
                    ),
                    1,
                )
                stored_container = test_store.GetAttributeContainerByIndex(
                    attribute_container.CONTAINER_TYPE, 0
                )
                self.assertIsNotNone(stored_container)
                self.assertEqual(stored_container.attribute, "persisted")
            finally:
                test_store.Close()


if __name__ == "__main__":
    unittest.main()
