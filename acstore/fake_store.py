"""Fake (in-memory only) attribute container store for testing."""

import ast
import collections

from acstore import interface
from acstore.containers import interface as containers_interface


class FakeAttributeContainerStore(interface.AttributeContainerStore):
    """Fake (in-memory only) attribute container store."""

    def __init__(self):
        """Initializes a fake (in-memory only) store."""
        super().__init__()
        self._attribute_container_indexes = {}
        self._attribute_containers = {}
        self._is_open = False

    def _GetAttributeContainersWithFilter(self, container_type, filter_ast=None):
        """Retrieves a specific type of attribute containers.

        Args:
          container_type (str): attribute container type.
          filter_ast (Optional[ast.AST]): parsed filter expression AST.

        Yields:
          AttributeContainer: attribute container.
        """
        lookup_type = container_type.lower()
        for attribute_container in self._attribute_containers.get(
            lookup_type, {}
        ).values():
            if attribute_container.MatchesExpression(filter_ast):
                yield interface.CopyAttributeContainer(attribute_container)

    def _RaiseIfNotReadable(self):
        """Raises if the store is not readable.

        Raises:
          OSError: if the store cannot be read from.
        """
        if not self._is_open:
            raise OSError("Unable to read from closed storage writer.")

    def _RaiseIfNotWritable(self):
        """Raises if the storage file is not writable.

        Raises:
          OSError: when the storage writer is closed.
        """
        if not self._is_open:
            raise OSError("Unable to write to closed storage writer.")

    def _WriteExistingAttributeContainer(self, container):
        """Writes an existing attribute container to the store.

        Args:
          container (AttributeContainer): attribute container.

        Raises:
          OSError: if an unsupported identifier is provided or if the attribute
              container does not exist.
        """
        identifier = container.GetIdentifier()
        lookup_type = container.CONTAINER_TYPE.lower()
        if (
            not identifier
            or not identifier.name
            or identifier.name.lower() != lookup_type
            or identifier.sequence_number is None
        ):
            raise OSError(
                f"Missing attribute container: {container.CONTAINER_TYPE:s} with "
                f"identifier: {identifier!s}"
            )

        lookup_key = f"{lookup_type:s}.{identifier.sequence_number:d}"

        containers = self._attribute_containers.get(lookup_type)
        if containers is None or lookup_key not in containers:
            identifier_string = identifier.CopyToString()
            raise OSError(
                f"Missing attribute container: {container.CONTAINER_TYPE:s} with "
                f"identifier: {identifier_string!s}"
            )

        # Make sure the fake storage preserves the state of the attribute container.
        containers[lookup_key] = interface.CopyAttributeContainer(container)

    def _WriteNewAttributeContainer(self, container):
        """Writes a new attribute container to the store.

        Args:
          container (AttributeContainer): attribute container.
        """
        lookup_type = container.CONTAINER_TYPE.lower()
        containers = self._attribute_containers.get(lookup_type)
        if containers is None:
            containers = collections.OrderedDict()
            self._attribute_containers[lookup_type] = containers

        container_indexes = self._attribute_container_indexes.get(lookup_type, None)
        if container_indexes is None:
            container_indexes = []
            self._attribute_container_indexes[lookup_type] = container_indexes

        next_sequence_number = self._GetAttributeContainerNextSequenceNumber(
            container.CONTAINER_TYPE
        )

        identifier = containers_interface.AttributeContainerIdentifier(
            name=container.CONTAINER_TYPE, sequence_number=next_sequence_number
        )
        container.SetIdentifier(identifier)

        lookup_key = f"{lookup_type:s}.{next_sequence_number:d}"

        # Make sure the fake storage preserves the state of the attribute container.
        containers[lookup_key] = interface.CopyAttributeContainer(container)
        container_indexes.append(lookup_key)

    def Close(self):
        """Closes the store.

        Raises:
          OSError: if the store is already closed.
        """
        if not self._is_open:
            raise OSError("Store already closed.")

        self._is_open = False

    def GetAttributeContainerByIdentifier(self, container_type, identifier):
        """Retrieves a specific type of container with a specific identifier.

        Args:
          container_type (str): container type.
          identifier (AttributeContainerIdentifier): attribute container identifier.

        Returns:
          AttributeContainer: attribute container or None if not available.

        Raises:
          OSError: if the store cannot be read from.
        """
        self._RaiseIfNotReadable()

        lookup_type = container_type.lower()
        if (
            not identifier
            or not identifier.name
            or identifier.name.lower() != lookup_type
            or identifier.sequence_number is None
        ):
            return None

        containers = self._attribute_containers.get(lookup_type, {})

        lookup_key = f"{lookup_type:s}.{identifier.sequence_number:d}"
        attribute_container = containers.get(lookup_key)
        if attribute_container:
            return interface.CopyAttributeContainer(attribute_container)

        return None

    def GetAttributeContainerByIndex(self, container_type, index):
        """Retrieves a specific attribute container.

        Args:
          container_type (str): attribute container type.
          index (int): attribute container index.

        Returns:
          AttributeContainer: attribute container or None if not available.

        Raises:
          OSError: if the store cannot be read from.
        """
        self._RaiseIfNotReadable()

        lookup_type = container_type.lower()
        containers = self._attribute_containers.get(lookup_type, {})
        number_of_containers = len(containers)
        if index < 0 or index >= number_of_containers:
            return None

        container_indexes = self._attribute_container_indexes.get(lookup_type, None)
        lookup_key = container_indexes[index]

        return interface.CopyAttributeContainer(containers[lookup_key])

    def GetAttributeContainers(self, container_type, filter_expression=None):
        """Retrieves a specific type of attribute containers.

        Args:
          container_type (str): attribute container type.
          filter_expression (Optional[str]): expression to filter the resulting
              attribute containers by.

        Returns:
          generator(AttributeContainer): attribute container generator.

        Raises:
          OSError: if the store cannot be read from.
          TypeError: if the filter expression is not supported.
        """
        self._RaiseIfNotReadable()

        filter_ast = None
        if filter_expression:
            filter_ast = ast.parse(filter_expression, mode="eval").body
            if not isinstance(filter_ast, (ast.BoolOp, ast.Compare)):
                raise TypeError(filter_ast)

        return self._GetAttributeContainersWithFilter(
            container_type, filter_ast=filter_ast
        )

    def GetNumberOfAttributeContainers(self, container_type):
        """Retrieves the number of a specific type of attribute containers.

        Args:
          container_type (str): attribute container type.

        Returns:
          int: the number of containers of a specified type.
        """
        containers = self._attribute_containers.get(container_type.lower(), {})
        return len(containers)

    def HasAttributeContainers(self, container_type):
        """Determines if a store contains a specific type of attribute container.

        Args:
          container_type (str): attribute container type.

        Returns:
          bool: True if the store contains the specified type of attribute
              containers.
        """
        containers = self._attribute_containers.get(container_type.lower(), {})
        return bool(containers)

    def Open(self, **kwargs):
        """Opens the store.

        Raises:
          OSError: if the store is already opened.
        """
        if self._is_open:
            raise OSError("Store already opened.")

        self._is_open = True
