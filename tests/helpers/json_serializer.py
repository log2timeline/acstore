#!/usr/bin/env python3
"""Tests for the attribute container JSON serializer."""

import unittest

from acstore import interface
from acstore.containers import interface as containers_interface
from acstore.containers import manager
from acstore.helpers import json_serializer
from acstore.helpers import schema as schema_helper

from tests import test_lib as shared_test_lib


class _TestPairSerializer(interface.AttributeSerializer):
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


class _TestIdentifierContainer(containers_interface.AttributeContainer):
    """Attribute container with identifier and custom attributes for testing."""

    CONTAINER_TYPE = "test_identifier_container"

    SCHEMA = {"pair": "test.JSONPair", "reference": "AttributeContainerIdentifier"}

    def __init__(self):
        """Initializes an attribute container."""
        super().__init__()
        self.pair = None
        self.reference = None
        self.tags = None


class AttributeContainerJSONSerializerTest(shared_test_lib.BaseTestCase):
    """Tests for the attribute container JSON serializer."""

    _TEST_MANAGER = manager.AttributeContainersManager
    _TEST_SERIALIZER = json_serializer.AttributeContainerJSONSerializer

    def testConvertAttributeContainerToJSON(self):
        """Tests the ConvertAttributeContainerToJSON function."""
        attribute_container = shared_test_lib.TestAttributeContainer()
        attribute_container.attribute = "MyAttribute"

        expected_json_dict = {
            "__container_type__": "test_container",
            "__type__": "AttributeContainer",
            "attribute": "MyAttribute",
        }

        json_dict = self._TEST_SERIALIZER.ConvertAttributeContainerToJSON(
            attribute_container
        )
        self.assertEqual(json_dict, expected_json_dict)

        self._TEST_MANAGER.RegisterAttributeContainer(_TestIdentifierContainer)
        schema_helper.SchemaHelper.RegisterDataType(
            "test.JSONPair", {"json": _TestPairSerializer()}
        )
        try:
            container = _TestIdentifierContainer()
            container.reference = containers_interface.AttributeContainerIdentifier(
                name="test_container", sequence_number=7
            )
            container.pair = ("a", "b")
            container.tags = {"tag1"}

            json_dict = self._TEST_SERIALIZER.ConvertAttributeContainerToJSON(container)
            self.assertEqual(
                json_dict,
                {
                    "__container_type__": "test_identifier_container",
                    "__type__": "AttributeContainer",
                    "pair": {"first": "a", "second": "b"},
                    "reference": "test_container.7",
                    "tags": ["tag1"],
                },
            )

        finally:
            schema_helper.SchemaHelper.DeregisterDataType("test.JSONPair")
            self._TEST_MANAGER.DeregisterAttributeContainer(_TestIdentifierContainer)

    def testConvertJSONToAttributeContainer(self):
        """Tests the ConvertJSONToAttributeContainer function."""
        json_dict = {
            "__container_type__": "test_container",
            "__type__": "AttributeContainer",
            "attribute": "MyAttribute",
        }

        self._TEST_MANAGER.RegisterAttributeContainer(
            shared_test_lib.TestAttributeContainer
        )

        try:
            attribute_container = self._TEST_SERIALIZER.ConvertJSONToAttributeContainer(
                json_dict
            )

        finally:
            self._TEST_MANAGER.DeregisterAttributeContainer(
                shared_test_lib.TestAttributeContainer
            )

        self.assertIsNotNone(attribute_container)
        self.assertEqual(attribute_container.CONTAINER_TYPE, "test_container")
        self.assertEqual(attribute_container.attribute, "MyAttribute")

        self._TEST_MANAGER.RegisterAttributeContainer(_TestIdentifierContainer)
        schema_helper.SchemaHelper.RegisterDataType(
            "test.JSONPair", {"json": _TestPairSerializer()}
        )
        try:
            null_ref_json = {
                "__container_type__": "test_identifier_container",
                "__type__": "AttributeContainer",
                "reference": None,
                "unknown_attribute": "ignored",
            }
            container = self._TEST_SERIALIZER.ConvertJSONToAttributeContainer(
                null_ref_json
            )
            self.assertIsNone(container.reference)
            self.assertFalse(hasattr(container, "unknown_attribute"))

            populated_json = {
                "__container_type__": "test_identifier_container",
                "__type__": "AttributeContainer",
                "pair": {"first": "a", "second": "b"},
                "reference": "test_container.7",
            }
            container = self._TEST_SERIALIZER.ConvertJSONToAttributeContainer(
                populated_json
            )
            self.assertEqual(container.pair, ("a", "b"))
            self.assertEqual(container.reference.CopyToString(), "test_container.7")

        finally:
            schema_helper.SchemaHelper.DeregisterDataType("test.JSONPair")
            self._TEST_MANAGER.DeregisterAttributeContainer(_TestIdentifierContainer)


if __name__ == "__main__":
    unittest.main()
