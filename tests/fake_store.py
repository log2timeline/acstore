#!/usr/bin/env python3
"""Tests for the fake (in-memory only) store."""

import unittest

from acstore import fake_store
from acstore.containers import interface as containers_interface

from tests import test_lib


class _TestMixedCaseFakeContainer(containers_interface.AttributeContainer):
    """Attribute container with a mixed-case type name for fake store tests."""

    CONTAINER_TYPE = "TestMixedCaseFake"

    def __init__(self):
        """Initializes a test attribute container."""
        super().__init__()
        self.attribute = None


class FakeAttributeContainerStoreTest(test_lib.BaseTestCase):
    """Tests for the fake (in-memory only) store."""

    # pylint: disable=protected-access

    def testRaiseIfNotReadable(self):
        """Tests the _RaiseIfNotReadable function."""
        test_store = fake_store.FakeAttributeContainerStore()

        with self.assertRaises(OSError):
            test_store._RaiseIfNotReadable()

    def testRaiseIfNotWritable(self):
        """Tests the _RaiseIfNotWritable function."""
        test_store = fake_store.FakeAttributeContainerStore()

        with self.assertRaises(OSError):
            test_store._RaiseIfNotWritable()

    def testWriteExistingAttributeContainer(self):
        """Tests the _WriteExistingAttributeContainer function."""
        attribute_container = test_lib.TestAttributeContainer()

        test_store = fake_store.FakeAttributeContainerStore()
        test_store.Open()

        number_of_containers = test_store.GetNumberOfAttributeContainers(
            attribute_container.CONTAINER_TYPE
        )
        self.assertEqual(number_of_containers, 0)

        with self.assertRaises(OSError):
            test_store._WriteExistingAttributeContainer(attribute_container)

        test_store._WriteNewAttributeContainer(attribute_container)

        number_of_containers = test_store.GetNumberOfAttributeContainers(
            attribute_container.CONTAINER_TYPE
        )
        self.assertEqual(number_of_containers, 1)

        test_store._WriteExistingAttributeContainer(attribute_container)

        number_of_containers = test_store.GetNumberOfAttributeContainers(
            attribute_container.CONTAINER_TYPE
        )
        self.assertEqual(number_of_containers, 1)

        test_store.Close()

        with self.assertRaises(OSError):
            test_store.GetNumberOfAttributeContainers(
                attribute_container.CONTAINER_TYPE
            )

    def testWriteNewAttributeContainer(self):
        """Tests the _WriteNewAttributeContainer function."""
        attribute_container = test_lib.TestAttributeContainer()

        test_store = fake_store.FakeAttributeContainerStore()
        test_store.Open()

        number_of_containers = test_store.GetNumberOfAttributeContainers(
            attribute_container.CONTAINER_TYPE
        )
        self.assertEqual(number_of_containers, 0)

        test_store._WriteNewAttributeContainer(attribute_container)

        number_of_containers = test_store.GetNumberOfAttributeContainers(
            attribute_container.CONTAINER_TYPE
        )
        self.assertEqual(number_of_containers, 1)

        test_store.Close()

        with self.assertRaises(OSError):
            test_store.GetNumberOfAttributeContainers(
                attribute_container.CONTAINER_TYPE
            )

    def testAddAttributeContainer(self):
        """Tests the AddAttributeContainer function."""
        attribute_container = test_lib.TestAttributeContainer()
        attribute_container.attribute = "first"

        test_store = fake_store.FakeAttributeContainerStore()
        test_store.Open()

        number_of_containers = test_store.GetNumberOfAttributeContainers(
            attribute_container.CONTAINER_TYPE
        )
        self.assertEqual(number_of_containers, 0)

        test_store.AddAttributeContainer(attribute_container)
        attribute_container.attribute = "mutated_after_add"

        second_container = test_lib.TestAttributeContainer()
        second_container.attribute = "second"
        test_store.AddAttributeContainer(second_container)

        number_of_containers = test_store.GetNumberOfAttributeContainers(
            attribute_container.CONTAINER_TYPE
        )
        self.assertEqual(number_of_containers, 2)

        # Verify Copy isolation on write and all read paths.
        by_index = test_store.GetAttributeContainerByIndex(
            attribute_container.CONTAINER_TYPE, 0
        )
        self.assertEqual(by_index.attribute, "first")
        by_index.attribute = "mutated_by_index"

        by_identifier = test_store.GetAttributeContainerByIdentifier(
            attribute_container.CONTAINER_TYPE, attribute_container.GetIdentifier()
        )
        self.assertEqual(by_identifier.attribute, "first")
        by_identifier.attribute = "mutated_by_identifier"

        filtered = list(
            test_store.GetAttributeContainers(
                attribute_container.CONTAINER_TYPE,
                filter_expression='attribute == "first"',
            )
        )
        self.assertEqual(len(filtered), 1)
        filtered[0].attribute = "mutated_from_filter"

        reloaded = test_store.GetAttributeContainerByIndex(
            attribute_container.CONTAINER_TYPE, 0
        )
        self.assertEqual(reloaded.attribute, "first")

        test_store.Close()

        with self.assertRaises(OSError):
            test_store.GetNumberOfAttributeContainers(
                attribute_container.CONTAINER_TYPE
            )

        with self.assertRaises(OSError):
            test_store.AddAttributeContainer(attribute_container)

    def testGetAttributeContainerByIdentifier(self):
        """Tests the GetAttributeContainerByIdentifier function."""
        attribute_container = test_lib.TestAttributeContainer()

        test_store = fake_store.FakeAttributeContainerStore()
        test_store.Open()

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

        wrong_type_identifier = containers_interface.AttributeContainerIdentifier(
            name="other_container", sequence_number=1
        )
        self.assertIsNone(
            test_store.GetAttributeContainerByIdentifier(
                attribute_container.CONTAINER_TYPE, wrong_type_identifier
            )
        )

        test_store.Close()

    def testGetAttributeContainerByIndex(self):
        """Tests the GetAttributeContainerByIndex function."""
        attribute_container = test_lib.TestAttributeContainer()

        test_store = fake_store.FakeAttributeContainerStore()
        test_store.Open()

        container = test_store.GetAttributeContainerByIndex(
            attribute_container.CONTAINER_TYPE, 0
        )
        self.assertIsNone(container)

        test_store.AddAttributeContainer(attribute_container)

        container = test_store.GetAttributeContainerByIndex(
            attribute_container.CONTAINER_TYPE, 0
        )
        self.assertIsNotNone(container)

        test_store.Close()

        with self.assertRaises(OSError):
            test_store.GetAttributeContainerByIndex(
                attribute_container.CONTAINER_TYPE, 0
            )

        with self.assertRaises(OSError):
            test_store.GetAttributeContainers(attribute_container.CONTAINER_TYPE)

    def testGetAttributeContainers(self):
        """Tests the GetAttributeContainers function."""
        attribute_container = test_lib.TestAttributeContainer()
        attribute_container.attribute = "8f0bf95a7959baad9666b21a7feed79d"

        test_store = fake_store.FakeAttributeContainerStore()
        test_store.Open()

        containers = list(
            test_store.GetAttributeContainers(attribute_container.CONTAINER_TYPE)
        )
        self.assertEqual(len(containers), 0)

        test_store.AddAttributeContainer(attribute_container)

        containers = list(
            test_store.GetAttributeContainers(attribute_container.CONTAINER_TYPE)
        )
        self.assertEqual(len(containers), 1)

        filter_expression = 'attribute == "8f0bf95a7959baad9666b21a7feed79d"'
        containers = list(
            test_store.GetAttributeContainers(
                attribute_container.CONTAINER_TYPE, filter_expression=filter_expression
            )
        )
        self.assertEqual(len(containers), 1)

        filter_expression = 'attribute != "8f0bf95a7959baad9666b21a7feed79d"'
        containers = list(
            test_store.GetAttributeContainers(
                attribute_container.CONTAINER_TYPE, filter_expression=filter_expression
            )
        )
        self.assertEqual(len(containers), 0)

        with self.assertRaises(TypeError):
            list(
                test_store.GetAttributeContainers(
                    attribute_container.CONTAINER_TYPE, filter_expression="attribute"
                )
            )

        mixed_container = _TestMixedCaseFakeContainer()
        mixed_container.attribute = "value"
        test_store.AddAttributeContainer(mixed_container)

        self.assertEqual(
            test_store.GetNumberOfAttributeContainers("testmixedcasefake"), 1
        )
        self.assertTrue(test_store.HasAttributeContainers("testmixedcasefake"))
        self.assertEqual(
            len(list(test_store.GetAttributeContainers("testmixedcasefake"))), 1
        )

        test_store.Close()

    def testGetNumberOfAttributeContainers(self):
        """Tests the GetNumberOfAttributeContainers function."""
        attribute_container = test_lib.TestAttributeContainer()

        test_store = fake_store.FakeAttributeContainerStore()
        test_store.Open()

        number_of_containers = test_store.GetNumberOfAttributeContainers(
            attribute_container.CONTAINER_TYPE
        )
        self.assertEqual(number_of_containers, 0)

        test_store.AddAttributeContainer(attribute_container)

        number_of_containers = test_store.GetNumberOfAttributeContainers(
            attribute_container.CONTAINER_TYPE
        )
        self.assertEqual(number_of_containers, 1)

        test_store.Close()

        with self.assertRaises(OSError):
            test_store.GetNumberOfAttributeContainers(
                attribute_container.CONTAINER_TYPE
            )

    def testHasAttributeContainers(self):
        """Tests the HasAttributeContainers function."""
        attribute_container = test_lib.TestAttributeContainer()

        test_store = fake_store.FakeAttributeContainerStore()
        test_store.Open()

        result = test_store.HasAttributeContainers(attribute_container.CONTAINER_TYPE)
        self.assertFalse(result)

        test_store.AddAttributeContainer(attribute_container)

        result = test_store.HasAttributeContainers(attribute_container.CONTAINER_TYPE)
        self.assertTrue(result)

        test_store.Close()

        with self.assertRaises(OSError):
            test_store.HasAttributeContainers(attribute_container.CONTAINER_TYPE)

    def testOpenClose(self):
        """Tests the Open and Close functions."""
        test_store = fake_store.FakeAttributeContainerStore()
        test_store.Open()
        test_store.Close()

        test_store.Open()
        test_store.Close()

        test_store = fake_store.FakeAttributeContainerStore()
        test_store.Open()
        test_store.Close()

        test_store.Open()

        with self.assertRaises(OSError):
            test_store.Open()

        test_store.Close()

        with self.assertRaises(OSError):
            test_store.Close()

    def testUpdateAttributeContainer(self):
        """Tests the UpdateAttributeContainer function."""
        attribute_container = test_lib.TestAttributeContainer()

        test_store = fake_store.FakeAttributeContainerStore()
        test_store.Open()

        number_of_containers = test_store.GetNumberOfAttributeContainers(
            attribute_container.CONTAINER_TYPE
        )
        self.assertEqual(number_of_containers, 0)

        with self.assertRaises(OSError):
            test_store.UpdateAttributeContainer(attribute_container)

        test_store.AddAttributeContainer(attribute_container)

        number_of_containers = test_store.GetNumberOfAttributeContainers(
            attribute_container.CONTAINER_TYPE
        )
        self.assertEqual(number_of_containers, 1)

        attribute_container.attribute = "saved"
        test_store.UpdateAttributeContainer(attribute_container)
        attribute_container.attribute = "mutated_after_update"

        stored_container = test_store.GetAttributeContainerByIndex(
            attribute_container.CONTAINER_TYPE, 0
        )
        self.assertEqual(stored_container.attribute, "saved")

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

        test_store.Close()


if __name__ == "__main__":
    unittest.main()
