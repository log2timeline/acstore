"""YAML-based attribute container definitions file."""

import re

import yaml

from acstore import errors
from acstore.containers import interface
from acstore.helpers import schema


# TODO: merge this into interface.AttributeContainer once Plaso has been
# changed to no longer support attributes containers without a schema.
class AttributeContainerWithSchema(interface.AttributeContainer):
    """Attribute container with schema."""

    SCHEMA = {}

    def __init__(self):
        """Initializes an attribute container with schema."""
        super().__init__()
        for attribute_name in self.SCHEMA:
            setattr(self, attribute_name, None)


class YAMLAttributeContainerDefinitionsFile:
    """YAML-based attribute container definitions file.

    A YAML-based attribute container definitions file contains one or more
    attribute container definitions. An attribute container definition consists
    of:

    name: windows_eventlog_message_file
    attributes:
    - name: path
      type: str
    - name: windows_path
      type: str

    Where:
    * name, unique identifier of the attribute container;
    * attributes, defines the attributes of the container.
    """

    _IDENTIFIER_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_]*$")

    _SUPPORTED_ATTRIBUTE_KEYS = frozenset(["name", "type"])

    _SUPPORTED_KEYS = frozenset(["attributes", "name"])

    def _ReadDefinition(self, definition_values):
        """Reads a definition from a dictionary.

        Args:
          definition_values (dict[str, object]): attribute container definition
              values.

        Returns:
          AttributeContainer: an attribute container.

        Raises:
          ParseError: if the definition is not set or incorrect.
        """
        if not definition_values or not isinstance(definition_values, dict):
            raise errors.ParseError(
                "Missing or invalid attribute container definition values."
            )

        different_keys = set(definition_values) - self._SUPPORTED_KEYS
        if different_keys:
            different_keys = ", ".join(sorted(different_keys))
            raise errors.ParseError(f"Undefined keys: {different_keys:s}")

        container_name = definition_values.get("name")
        if (
            not container_name
            or not isinstance(container_name, str)
            or not self._IDENTIFIER_RE.match(container_name)
        ):
            raise errors.ParseError(
                "Invalid attribute container definition missing or invalid name."
            )

        attributes = definition_values.get("attributes")
        if not attributes or not isinstance(attributes, list):
            raise errors.ParseError(
                f"Invalid attribute container definition: {container_name:s} "
                f"missing or invalid attributes."
            )

        class_name = "".join([element.title() for element in container_name.split("_")])

        class_attributes = {"CONTAINER_TYPE": container_name}
        container_schema = {}

        for attribute_index, attribute_values in enumerate(attributes):
            if not isinstance(attribute_values, dict):
                raise errors.ParseError(
                    f"Invalid attribute container definition: {container_name:s} "
                    f"invalid attribute at index: {attribute_index:d}."
                )

            different_attribute_keys = (
                set(attribute_values) - self._SUPPORTED_ATTRIBUTE_KEYS
            )
            if different_attribute_keys:
                different_attribute_keys = ", ".join(sorted(different_attribute_keys))
                raise errors.ParseError(
                    f"Invalid attribute container definition: {container_name:s} "
                    f"undefined attribute keys: {different_attribute_keys:s}"
                )

            attribute_name = attribute_values.get("name")
            if (
                not attribute_name
                or not isinstance(attribute_name, str)
                or not self._IDENTIFIER_RE.match(attribute_name)
            ):
                raise errors.ParseError(
                    f"Invalid attribute container definition: {container_name:s} name "
                    f"missing or invalid for attribute: {attribute_index:d}."
                )

            if attribute_name in container_schema or hasattr(
                AttributeContainerWithSchema, attribute_name
            ):
                raise errors.ParseError(
                    f"Invalid attribute container definition: {container_name:s} "
                    f"attribute: {attribute_name:s} already set."
                )

            attribute_data_type = attribute_values.get("type")
            if not attribute_data_type:
                raise errors.ParseError(
                    f"Invalid attribute container definition: {container_name:s} type "
                    f"missing of attribute: {attribute_name:s}."
                )

            if not schema.SchemaHelper.HasDataType(attribute_data_type):
                raise errors.ParseError(
                    f"Invalid attribute container definition: {container_name:s} type "
                    f"attribute: {attribute_name:s} unsupported data type: "
                    f"{attribute_data_type:s}."
                )

            container_schema[attribute_name] = attribute_data_type

        class_attributes["SCHEMA"] = container_schema

        # TODO: add support for _SERIALIZABLE_PROTECTED_ATTRIBUTES.

        return type(class_name, (AttributeContainerWithSchema,), class_attributes)

    def _ReadFromFileObject(self, file_object):
        """Reads the definitions from a file-like object.

        Args:
          file_object (file): definitions file-like object.

        Yields:
          AttributeContainer: an attribute container.
        """
        try:
            yaml_generator = yaml.safe_load_all(file_object)

            for yaml_definition in yaml_generator:
                yield self._ReadDefinition(yaml_definition)
        except yaml.YAMLError as exception:
            raise errors.ParseError(
                f"Unable to parse YAML definitions with error: {exception!s}"
            ) from exception

    def ReadFromFile(self, path):
        """Reads the definitions from a YAML file.

        Args:
          path (str): path to a definitions file.

        Yields:
          AttributeContainer: an attribute container.
        """
        with open(path, encoding="utf-8") as file_object:
            yield from self._ReadFromFileObject(file_object)
