#!/usr/bin/env python3
"""Tests for the dependency helper."""

import io
import os
import tempfile
import types
import unittest

from utils import dependencies

from tests import test_lib


class DependencyDefinitionReaderTest(test_lib.BaseTestCase):
    """Tests for the dependency definition reader."""

    def testRead(self):
        """Tests the Read function."""
        reader = dependencies.DependencyDefinitionReader()
        config_data = io.StringIO(
            "[required_dependency]\n"
            "is_optional: false\n"
            "skip_check: false\n"
            "minimum_version: 1.0\n"
            "[optional_dependency]\n"
            "is_optional: true\n"
            "skip_check: true\n"
            "[default_dependency]\n"
            "minimum_version: 2.0\n"
        )

        definitions = {
            definition.name: definition for definition in reader.Read(config_data)
        }

        self.assertFalse(definitions["required_dependency"].is_optional)
        self.assertFalse(definitions["required_dependency"].skip_check)
        self.assertTrue(definitions["optional_dependency"].is_optional)
        self.assertTrue(definitions["optional_dependency"].skip_check)
        self.assertFalse(definitions["default_dependency"].is_optional)
        self.assertFalse(definitions["default_dependency"].skip_check)


class DependencyHelperTest(test_lib.BaseTestCase):
    """Tests for the dependency helper."""

    # pylint: disable=protected-access

    def testCheckPythonModuleVersion(self):
        """Tests the _CheckPythonModuleVersion function."""
        helper = dependencies.DependencyHelper()

        module_valid = types.SimpleNamespace(__version__="3.14.1rc2")
        result, _ = helper._CheckPythonModuleVersion(
            "test_module", module_valid, "__version__", "3.10", "4.0"
        )
        self.assertTrue(result)

        module_old = types.SimpleNamespace(__version__="2.0")
        result, _ = helper._CheckPythonModuleVersion(
            "test_module", module_old, "__version__", "3.10", None
        )
        self.assertFalse(result)

        module_new = types.SimpleNamespace(__version__="5.0")
        result, _ = helper._CheckPythonModuleVersion(
            "test_module", module_new, "__version__", None, "4.0"
        )
        self.assertFalse(result)

        module_non_numeric = types.SimpleNamespace(__version__="unknown")
        result, message = helper._CheckPythonModuleVersion(
            "test_module", module_non_numeric, "__version__", "1.0", None
        )
        self.assertFalse(result)
        self.assertIn("unable to parse module version", message)

    def testCheckDependencies(self):
        """Tests the CheckDependencies function."""
        with tempfile.TemporaryDirectory() as temp_directory:
            optional_ini = os.path.join(temp_directory, "optional.ini")
            with open(optional_ini, mode="w", encoding="utf-8") as file_object:
                file_object.write(
                    "[nonexistent_acstore_dependency]\nis_optional: true\n"
                )

            helper = dependencies.DependencyHelper(
                dependencies_file=optional_ini,
                test_dependencies_file=os.path.join(temp_directory, "missing.ini"),
            )
            self.assertTrue(helper.CheckDependencies(verbose_output=False))

            required_ini = os.path.join(temp_directory, "required.ini")
            with open(required_ini, mode="w", encoding="utf-8") as file_object:
                file_object.write(
                    "[nonexistent_acstore_dependency]\nis_optional: false\n"
                )

            helper = dependencies.DependencyHelper(
                dependencies_file=required_ini,
                test_dependencies_file=os.path.join(temp_directory, "missing.ini"),
            )
            self.assertFalse(helper.CheckDependencies(verbose_output=False))


if __name__ == "__main__":
    unittest.main()
