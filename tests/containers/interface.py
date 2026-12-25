#!/usr/bin/env python3
"""Tests for the attribute container interface."""

import ast
import copy
import unittest

from acstore.containers import interface

from tests import test_lib


class AttributeContainerIdentifierTest(test_lib.BaseTestCase):
    """Tests for the attribute container identifier."""

    def testDeepCopy(self):
        """Tests the __deepcopy__ function."""
        identifier = interface.AttributeContainerIdentifier(
            name="test_container", sequence_number=42
        )
        identifier_copy = copy.deepcopy(identifier)
        self.assertIsNot(identifier_copy, identifier)

        identifier.sequence_number = 43
        self.assertEqual(identifier_copy.CopyToString(), "test_container.42")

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

        empty_identifier = interface.AttributeContainerIdentifier()
        self.assertIsNone(empty_identifier.CopyToString())


class AttributeContainerTest(test_lib.BaseTestCase):
    """Tests for the attribute container interface."""

    # pylint: disable=protected-access

    def testDeepCopy(self):
        """Tests the __deepcopy__ function."""
        attribute_container = test_lib.TestAttributeContainer()
        attribute_container.SetIdentifier(
            interface.AttributeContainerIdentifier(
                name="test_container", sequence_number=1
            )
        )
        attribute_container.attribute = "original"
        attribute_container.values = [{"key": ["value"]}]
        attribute_container.same_values = attribute_container.values
        attribute_container.container = attribute_container

        container_copy = copy.deepcopy(attribute_container)
        self.assertIsInstance(container_copy, test_lib.TestAttributeContainer)
        self.assertIsNot(container_copy, attribute_container)
        self.assertIs(container_copy.container, container_copy)
        self.assertIs(container_copy.same_values, container_copy.values)

        attribute_container.attribute = "changed"
        attribute_container.values[0]["key"].append("changed")
        attribute_container.GetIdentifier().sequence_number = 2

        self.assertEqual(container_copy.attribute, "original")
        self.assertEqual(container_copy.values, [{"key": ["value"]}])
        self.assertEqual(container_copy.GetIdentifier().sequence_number, 1)

    def testCopyFromDict(self):
        """Tests the CopyFromDict function."""
        attribute_container = interface.AttributeContainer()
        attribute_container.CopyFromDict(
            {
                "": "ignored_empty",
                "_ignored": "hidden",
                "attribute_name": "MyName",
                "attribute_value": "MyValue",
            }
        )
        self.assertNotIn("", attribute_container.__dict__)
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

    def testGetAttributeValuesHash(self):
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

        attribute_container.mapping = {"b": 2, "a": 1}
        attribute_container.raw_bytes = b"\x01\x02"
        attribute_container.tags = {"beta", "alpha"}
        values_string = attribute_container.GetAttributeValuesString()
        self.assertIn("mapping: [('a', 1), ('b', 2)]", values_string)
        self.assertIn("raw_bytes: b'\\x01\\x02'", values_string)
        self.assertIn("tags: ['alpha', 'beta']", values_string)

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
        attribute_container.reference = interface.AttributeContainerIdentifier(
            name="test_container", sequence_number=1
        )

        self.assertTrue(attribute_container.MatchesExpression(""))
        self.assertTrue(attribute_container.MatchesExpression(None))

        result = attribute_container.MatchesExpression('name == "value"')
        self.assertTrue(result)

        result = attribute_container.MatchesExpression(
            ast.parse('name == "value"', mode="eval")
        )
        self.assertTrue(result)

        result = attribute_container.MatchesExpression(
            ast.parse('reference == "test_container.1"', mode="eval").body
        )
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
            attribute_container.MatchesExpression(123)

        with self.assertRaises(TypeError):
            attribute_container.MatchesExpression("1 == 1 == 1")

        with self.assertRaises(TypeError):
            attribute_container.MatchesExpression("count < 0")

        with self.assertRaises(TypeError):
            attribute_container.MatchesExpression("not count")

        with self.assertRaises(TypeError):
            attribute_container.MatchesExpression(
                ast.BoolOp(op=ast.BitAnd(), values=[])
            )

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
