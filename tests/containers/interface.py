#!/usr/bin/env python3
"""Tests for the attribute container interface."""

import unittest

from acstore.containers import interface

from tests import test_lib


class AttributeContainerIdentifierTest(test_lib.BaseTestCase):
    """Tests for the attribute container identifier."""

    def testCopyFromString(self):
        """Tests the CopyFromString function."""
        identifier = interface.AttributeContainerIdentifier()
        identifier.CopyFromString("test_container.42")
        self.assertEqual(identifier.name, "test_container")
        self.assertEqual(identifier.sequence_number, 42)

    def testCopyToString(self):
        """Tests the CopyToString function."""
        sequence_number = id(self)

        identifier = interface.AttributeContainerIdentifier(
            name="test_container", sequence_number=sequence_number
        )

        identifier_string = identifier.CopyToString()
        self.assertEqual(identifier_string, f"test_container.{sequence_number:d}")


class AttributeContainerTest(test_lib.BaseTestCase):
    """Tests for the attribute container interface."""

    # pylint: disable=protected-access

    def testCopyFromDict(self):
        """Tests the CopyFromDict function."""
        attribute_container = interface.AttributeContainer()
        attribute_container.CopyFromDict(
            {
                "_ignored": "hidden",
                "attribute_name": "MyName",
                "attribute_value": "MyValue",
            }
        )
        self.assertFalse(hasattr(attribute_container, "_ignored"))
        self.assertEqual(attribute_container.attribute_name, "MyName")
        self.assertEqual(attribute_container.attribute_value, "MyValue")

        setattr(
            attribute_container,
            "_SERIALIZABLE_PROTECTED_ATTRIBUTES",
            ["_protected_attribute"],
        )
        attribute_container.CopyFromDict({"_protected_attribute": "kept"})
        self.assertEqual(attribute_container._protected_attribute, "kept")

    def testCopyToDict(self):
        """Tests the CopyToDict function."""
        attribute_container = interface.AttributeContainer()
        attribute_container.attribute_name = "MyName"
        attribute_container.attribute_value = "MyValue"

        expected_dict = {"attribute_name": "MyName", "attribute_value": "MyValue"}

        test_dict = attribute_container.CopyToDict()

        self.assertEqual(test_dict, expected_dict)

    def testGetAttributeNames(self):
        """Tests the GetAttributeNames function."""
        attribute_container = interface.AttributeContainer()
        attribute_container._protected_attribute = "protected"
        attribute_container.attribute_name = "MyName"
        attribute_container.attribute_value = "MyValue"

        expected_attribute_names = ["attribute_name", "attribute_value"]

        attribute_names = sorted(attribute_container.GetAttributeNames())

        self.assertEqual(attribute_names, expected_attribute_names)

        setattr(
            attribute_container,
            "_SERIALIZABLE_PROTECTED_ATTRIBUTES",
            ["_protected_attribute"],
        )

        expected_attribute_names = [
            "_protected_attribute",
            "attribute_name",
            "attribute_value",
        ]

        attribute_names = sorted(attribute_container.GetAttributeNames())

        self.assertEqual(attribute_names, expected_attribute_names)

    def testGetAttributes(self):
        """Tests the GetAttributes function."""
        attribute_container = interface.AttributeContainer()
        attribute_container._protected_attribute = "protected"
        attribute_container.attribute_name = "MyName"
        attribute_container.attribute_value = "MyValue"

        expected_attributes = [
            ("attribute_name", "MyName"),
            ("attribute_value", "MyValue"),
        ]

        attributes = sorted(attribute_container.GetAttributes())

        self.assertEqual(attributes, expected_attributes)

        setattr(
            attribute_container,
            "_SERIALIZABLE_PROTECTED_ATTRIBUTES",
            ["_protected_attribute"],
        )

        expected_attributes = [
            ("_protected_attribute", "protected"),
            ("attribute_name", "MyName"),
            ("attribute_value", "MyValue"),
        ]

        attributes = sorted(attribute_container.GetAttributes())

        self.assertEqual(attributes, expected_attributes)

    def testGetAttributeValueHash(self):
        """Tests the GetAttributeValuesHash function."""
        attribute_container = interface.AttributeContainer()
        attribute_container._protected_attribute = "protected"
        attribute_container.attribute_name = "MyName"
        attribute_container.attribute_value = "MyValue"

        attribute_values_hash1 = attribute_container.GetAttributeValuesHash()

        attribute_container.attribute_value = "changes"

        attribute_values_hash2 = attribute_container.GetAttributeValuesHash()

        self.assertNotEqual(attribute_values_hash1, attribute_values_hash2)

        attribute_container.attribute_value = "MyValue"

        setattr(
            attribute_container,
            "_SERIALIZABLE_PROTECTED_ATTRIBUTES",
            ["_protected_attribute"],
        )

        attribute_values_hash2 = attribute_container.GetAttributeValuesHash()

        self.assertNotEqual(attribute_values_hash1, attribute_values_hash2)

    def testGetAttributeValuesString(self):
        """Tests the GetAttributeValuesString function."""
        attribute_container = interface.AttributeContainer()
        attribute_container._protected_attribute = "protected"
        attribute_container.attribute_name = "MyName"
        attribute_container.attribute_value = "MyValue"

        attribute_values_string1 = attribute_container.GetAttributeValuesString()

        attribute_container.attribute_value = "changes"

        attribute_values_string2 = attribute_container.GetAttributeValuesString()

        self.assertNotEqual(attribute_values_string1, attribute_values_string2)

        attribute_container.attribute_value = "MyValue"

        setattr(
            attribute_container,
            "_SERIALIZABLE_PROTECTED_ATTRIBUTES",
            ["_protected_attribute"],
        )

        attribute_values_string2 = attribute_container.GetAttributeValuesString()

        self.assertNotEqual(attribute_values_string1, attribute_values_string2)

    def testGetIdentifier(self):
        """Tests the GetIdentifier function."""
        attribute_container = interface.AttributeContainer()

        identifier = attribute_container.GetIdentifier()

        self.assertIsNotNone(identifier)

    def testMatchesExpression(self):
        """Tests the MatchesExpression function."""
        attribute_container = interface.AttributeContainer()
        attribute_container.name = "value"
        attribute_container.count = -5
        attribute_container.empty = None

        result = attribute_container.MatchesExpression('name == "value"')
        self.assertTrue(result)

        result = attribute_container.MatchesExpression('name == "bogus"')
        self.assertFalse(result)

        result = attribute_container.MatchesExpression("bogus")
        self.assertFalse(result)

        result = attribute_container.MatchesExpression(
            'empty == "x" or name == "value"'
        )
        self.assertTrue(result)

        result = attribute_container.MatchesExpression(
            '(name == "other" or name == "value") and count == -5'
        )
        self.assertTrue(result)

        with self.assertRaises(TypeError):
            attribute_container.MatchesExpression(
                "().__class__.__base__.__subclasses__()"
            )

    def testSetIdentifier(self):
        """Tests the SetIdentifier function."""
        attribute_container = interface.AttributeContainer()

        attribute_container.SetIdentifier(None)


if __name__ == "__main__":
    unittest.main()
