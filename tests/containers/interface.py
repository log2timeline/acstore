#!/usr/bin/env python3
"""Tests for the attribute container interface."""

import ast
import unittest

from acstore.containers import interface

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


class _TestCustomNewObject:
    """Object with custom __new__ for plain-dict inspection testing."""

    def __new__(cls):
        """Creates a new instance."""
        return super().__new__(cls)


class _TestCustomReduceObject:
    """Object with custom __reduce__ for plain-dict inspection testing."""

    def __reduce__(self):
        """Reduces the object for serialization."""
        return (_TestCustomReduceObject, ())


class _TestCustomReduceExObject:
    """Object with custom __reduce_ex__ for plain-dict inspection testing."""

    def __reduce_ex__(self, protocol):
        """Reduces the object for serialization."""
        return (_TestCustomReduceExObject, ())


class _TestCustomGetStateObject:
    """Object with custom __getstate__ for plain-dict inspection testing."""

    def __getstate__(self):
        """Retrieves object state."""
        return {}


class _TestCustomCopyObject:
    """Object with custom __copy__ for plain-dict inspection testing."""

    def __copy__(self):
        """Returns a shallow copy."""
        return _TestCustomCopyObject()


class _TestCustomSetStateObject:
    """Object with custom __setstate__ for plain-dict inspection testing."""

    def __setstate__(self, state):
        """Restores object state."""
        self.__dict__.update(state)


class _TestSlottedAttributeContainer(interface.AttributeContainer):
    """Slotted attribute container for Copy fallback testing."""

    CONTAINER_TYPE = "test_slotted_container"

    __slots__ = ("slot_values",)

    def __init__(self, slot_values=None):
        """Initializes a slotted test attribute container."""
        super().__init__()
        self.slot_values = slot_values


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

        empty_identifier = interface.AttributeContainerIdentifier()
        self.assertIsNone(empty_identifier.CopyToString())


class AttributeContainerTest(test_lib.BaseTestCase):
    """Tests for the attribute container interface."""

    # pylint: disable=protected-access

    def testIsPlainDictType(self):
        """Tests the _IsPlainDictType function."""
        container_cls = interface.AttributeContainer
        self.assertTrue(container_cls._IsPlainDictType(_TestNestedObject))
        self.assertTrue(container_cls._IsPlainDictType(test_lib.TestAttributeContainer))
        self.assertFalse(container_cls._IsPlainDictType(_TestCustomNewObject))
        self.assertFalse(container_cls._IsPlainDictType(_TestCustomReduceObject))
        self.assertFalse(container_cls._IsPlainDictType(_TestCustomReduceExObject))
        self.assertFalse(container_cls._IsPlainDictType(_TestCustomGetStateObject))
        self.assertFalse(container_cls._IsPlainDictType(_TestCustomCopyObject))
        self.assertFalse(container_cls._IsPlainDictType(_TestCustomDeepCopyObject))
        self.assertFalse(container_cls._IsPlainDictType(_TestCustomSetStateObject))
        self.assertFalse(container_cls._IsPlainDictType(_TestSlottedObject))
        self.assertFalse(container_cls._IsPlainDictType(_TestSlottedAttributeContainer))

    def testCopy(self):
        """Tests the Copy function."""
        attribute_container = test_lib.TestAttributeContainer()
        attribute_container.SetIdentifier(
            interface.AttributeContainerIdentifier(
                name="test_container", sequence_number=7
            )
        )
        shared_list = ["shared"]
        nested_identifier = interface.AttributeContainerIdentifier(
            name="nested_container", sequence_number=3
        )
        attribute_container.attribute = "original"
        attribute_container.list_attr = ["a", ["nested"], nested_identifier]
        attribute_container.tuple_attr = (1, ["in_tuple"])
        attribute_container.immutable_tuple = (1, "two", None)
        attribute_container.dict_attr = {"key": ["val"], ("k", 1): "plain"}
        attribute_container.set_attr = {"x", "y", (1, 2)}
        attribute_container.shared_a = shared_list
        attribute_container.shared_b = shared_list
        attribute_container.nested_obj = _TestNestedObject(
            "child", parent=_TestNestedObject("root")
        )
        attribute_container.slotted_obj = _TestSlottedObject(["slot_item"])
        attribute_container.custom_obj = _TestCustomDeepCopyObject("custom")
        attribute_container.cycle = attribute_container

        copied = attribute_container.Copy()

        self.assertIsNot(copied, attribute_container)
        self.assertEqual(copied.GetIdentifier().name, "test_container")
        self.assertEqual(copied.GetIdentifier().sequence_number, 7)
        self.assertIsNot(copied.GetIdentifier(), attribute_container.GetIdentifier())
        self.assertEqual(copied.list_attr[2].name, "nested_container")
        self.assertEqual(copied.list_attr[2].sequence_number, 3)
        self.assertIsNot(copied.list_attr[2], nested_identifier)
        self.assertIs(copied.shared_a, copied.shared_b)
        self.assertIsNot(copied.shared_a, shared_list)
        self.assertIs(copied.cycle, copied)
        self.assertEqual(copied.custom_obj.value, "custom_copied")
        self.assertIs(copied.immutable_tuple, attribute_container.immutable_tuple)

        # Mutating copied nested state must not affect the original container.
        copied.list_attr[1].append("changed")
        copied.list_attr[2].sequence_number = 99
        copied.tuple_attr[1].append("changed")
        copied.dict_attr["key"].append("changed")
        copied.set_attr.add("z")
        copied.shared_a.append("mutated")
        copied.nested_obj.parent.value = "mutated_root"
        copied.slotted_obj.value.append("changed")

        self.assertEqual(attribute_container.list_attr[:2], ["a", ["nested"]])
        self.assertEqual(nested_identifier.sequence_number, 3)
        self.assertEqual(attribute_container.tuple_attr, (1, ["in_tuple"]))
        self.assertEqual(
            attribute_container.dict_attr, {"key": ["val"], ("k", 1): "plain"}
        )
        self.assertEqual(attribute_container.set_attr, {"x", "y", (1, 2)})
        self.assertEqual(shared_list, ["shared"])
        self.assertEqual(attribute_container.nested_obj.parent.value, "root")
        self.assertEqual(attribute_container.slotted_obj.value, ["slot_item"])

        # Fallback path when the container class is not a plain __dict__ type.
        slotted_container = _TestSlottedAttributeContainer(slot_values=["item"])
        copied_slotted = slotted_container.Copy()
        self.assertIsNot(copied_slotted, slotted_container)
        copied_slotted.slot_values.append("changed")
        self.assertEqual(slotted_container.slot_values, ["item"])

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

        attribute_container.mixed_mapping = {None: 1, "a": 2}
        attribute_container.mixed_set = {1, "a"}
        mixed_values_string = attribute_container.GetAttributeValuesString()
        self.assertIn("mixed_mapping: [(None, 1), ('a', 2)]", mixed_values_string)
        self.assertIn("mixed_set: [1, 'a']", mixed_values_string)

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
