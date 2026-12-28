#!/usr/bin/env python3
"""Tests for the attribute container store interface."""

import unittest

from acstore import interface
from acstore.containers import interface as containers_interface
from acstore.containers import manager

from tests import test_lib


class _TestNestedObject:
    """Plain Python object with __dict__ state for copy testing."""

    def __init__(self, value, parent=None):
        """Initializes a nested test object."""
        self.value = value
        self.parent = parent


class _TestSlottedObject:
    """Slotted object for copy fallback testing."""

    __slots__ = ("value",)

    def __init__(self, value):
        """Initializes a slotted test object."""
        self.value = value


class _TestCustomDeepCopyObject:
    """Object with custom __deepcopy__ for copy fallback testing."""

    def __init__(self, value):
        """Initializes a custom deepcopy test object."""
        self.value = value

    def __deepcopy__(self, memo):
        """Returns a custom deep copy."""
        return _TestCustomDeepCopyObject(f"{self.value:s}_copied")


class AttributeContainerStoreTest(test_lib.BaseTestCase):
    """Tests for the attribute container store interface."""

    # pylint: disable=protected-access

    def testGetAttributeContainerNextSequenceNumber(self):
        """Tests the _GetAttributeContainerNextSequenceNumber function."""
        attribute_container = test_lib.TestAttributeContainer()

        test_store = interface.AttributeContainerStore()

        sequence_number = test_store._GetAttributeContainerNextSequenceNumber(
            attribute_container.CONTAINER_TYPE
        )
        self.assertEqual(sequence_number, 1)

        sequence_number = test_store._GetAttributeContainerNextSequenceNumber(
            attribute_container.CONTAINER_TYPE
        )
        self.assertEqual(sequence_number, 2)

    def testGetAttributeContainerSchema(self):
        """Tests the _GetAttributeContainerSchema function."""
        attribute_container = test_lib.TestAttributeContainer()

        test_store = interface.AttributeContainerStore()

        schema = test_store._GetAttributeContainerSchema(
            attribute_container.CONTAINER_TYPE
        )
        self.assertEqual(schema, {})

        manager.AttributeContainersManager.RegisterAttributeContainer(
            test_lib.TestAttributeContainer
        )

        try:
            schema = test_store._GetAttributeContainerSchema(
                attribute_container.CONTAINER_TYPE
            )
            self.assertEqual(schema, test_lib.TestAttributeContainer.SCHEMA)

        finally:
            manager.AttributeContainersManager.DeregisterAttributeContainer(
                test_lib.TestAttributeContainer
            )

    # TODO: add tests for _SetAttributeContainerNextSequenceNumber

    def testSetStorageProfiler(self):
        """Tests the SetStorageProfiler function."""
        test_store = interface.AttributeContainerStore()
        test_store.SetStorageProfiler(None)


class AttributeContainerStoreWithReadCacheTest(test_lib.BaseTestCase):
    """Tests for the attribute container store with read cache."""

    # pylint: disable=protected-access

    def testCacheAttributeContainerByIndex(self):
        """Tests the _CacheAttributeContainerByIndex function."""
        attribute_container = test_lib.TestAttributeContainer()
        attribute_container.attribute = "original"

        test_store = interface.AttributeContainerStoreWithReadCache()

        self.assertEqual(len(test_store._attribute_container_cache), 0)

        test_store._CacheAttributeContainerByIndex(attribute_container, 0)
        self.assertEqual(len(test_store._attribute_container_cache), 1)

        # Mutating the caller's object must not mutate the cached copy.
        attribute_container.attribute = "mutated"
        cached_container = test_store._GetCachedAttributeContainer(
            attribute_container.CONTAINER_TYPE, 0
        )
        self.assertEqual(cached_container.attribute, "original")

        # Updating an existing key at capacity must not evict another entry.
        setattr(test_store, "_MAXIMUM_CACHED_CONTAINERS", 2)
        test_store._CacheAttributeContainerByIndex(attribute_container, 1)
        test_store._CacheAttributeContainerByIndex(attribute_container, 0)
        self.assertEqual(len(test_store._attribute_container_cache), 2)
        self.assertIsNotNone(
            test_store._GetCachedAttributeContainer(
                attribute_container.CONTAINER_TYPE, 1
            )
        )

        # Inserting a new key at capacity evicts the least-recently-used entry.
        test_store._CacheAttributeContainerByIndex(attribute_container, 2)
        self.assertEqual(len(test_store._attribute_container_cache), 2)
        self.assertIsNone(
            test_store._GetCachedAttributeContainer(
                attribute_container.CONTAINER_TYPE, 0
            )
        )

    def testGetCachedAttributeContainer(self):
        """Tests the _GetCachedAttributeContainer function."""
        attribute_container = test_lib.TestAttributeContainer()
        attribute_container.attribute = "initial"

        test_store = interface.AttributeContainerStoreWithReadCache()

        cached_container = test_store._GetCachedAttributeContainer(
            attribute_container.CONTAINER_TYPE, 1
        )
        self.assertIsNone(cached_container)

        test_store._CacheAttributeContainerByIndex(attribute_container, 1)

        cached_container = test_store._GetCachedAttributeContainer(
            attribute_container.CONTAINER_TYPE, 1
        )
        self.assertIsNotNone(cached_container)

        # Mutating the returned copy must not affect later reads.
        cached_container.attribute = "changed"
        second_copy = test_store._GetCachedAttributeContainer(
            attribute_container.CONTAINER_TYPE, 1
        )
        self.assertEqual(second_copy.attribute, "initial")

    def testCopyAttributeContainer(self):
        """Tests the CopyAttributeContainer function."""
        attribute_container = test_lib.TestAttributeContainer()
        attribute_container.SetIdentifier(
            containers_interface.AttributeContainerIdentifier(
                name="test_container", sequence_number=7
            )
        )
        attribute_container.attribute = "original"
        attribute_container.list_attr = ["a", ["nested"]]
        attribute_container.tuple_attr = (1, ["in_tuple"])
        attribute_container.immutable_tuple = (1, "two", None)
        attribute_container.dict_attr = {"key": ["val"]}
        attribute_container.set_attr = {"x", "y"}
        attribute_container.nested_obj = _TestNestedObject(
            "child", parent=_TestNestedObject("root")
        )
        attribute_container.slotted_obj = _TestSlottedObject(["slot_item"])
        attribute_container.custom_obj = _TestCustomDeepCopyObject("custom")
        attribute_container.cycle = attribute_container

        copied = interface.CopyAttributeContainer(attribute_container)

        self.assertIsNot(copied, attribute_container)
        self.assertEqual(copied.GetIdentifier().name, "test_container")
        self.assertEqual(copied.GetIdentifier().sequence_number, 7)
        self.assertIsNot(copied.GetIdentifier(), attribute_container.GetIdentifier())
        self.assertIs(copied.cycle, copied)
        self.assertEqual(copied.custom_obj.value, "custom_copied")
        self.assertIs(copied.immutable_tuple, attribute_container.immutable_tuple)

        # Mutating copied nested state must not affect the original container.
        copied.list_attr[1].append("changed")
        copied.tuple_attr[1].append("changed")
        copied.dict_attr["key"].append("changed")
        copied.set_attr.add("z")
        copied.nested_obj.parent.value = "mutated_root"
        copied.slotted_obj.value.append("changed")

        self.assertEqual(attribute_container.list_attr, ["a", ["nested"]])
        self.assertEqual(attribute_container.tuple_attr, (1, ["in_tuple"]))
        self.assertEqual(attribute_container.dict_attr, {"key": ["val"]})
        self.assertEqual(attribute_container.set_attr, {"x", "y"})
        self.assertEqual(attribute_container.nested_obj.parent.value, "root")
        self.assertEqual(attribute_container.slotted_obj.value, ["slot_item"])


if __name__ == "__main__":
    unittest.main()
