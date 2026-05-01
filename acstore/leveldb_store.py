"""LevelDB-based attribute container store."""

import ast
import json
import os

import leveldb  # pylint: disable=import-error

from acstore import interface
from acstore.containers import interface as containers_interface
from acstore.helpers import json_serializer


class LevelDBAttributeContainerStore(interface.AttributeContainerStoreWithReadCache):
    """LevelDB-based attribute container store.

    Attributes:
      format_version (int): storage format version.
      serialization_format (str): serialization format.
    """

    _FORMAT_VERSION = 20230312

    def __init__(self):
        """Initializes a LevelDB attribute container store."""
        super().__init__()
        self._is_open = False
        self._json_serializer = json_serializer.AttributeContainerJSONSerializer
        self._leveldb_database = None
        self._read_only = True

        self.format_version = self._FORMAT_VERSION
        self.serialization_format = "json"

    def _GetAttributeContainersWithFilter(self, container_type, filter_ast=None):
        """Retrieves a specific type of attribute containers.

        Args:
          container_type (str): attribute container type.
          filter_ast (Optional[ast.AST]): parsed filter expression AST.

        Yields:
          AttributeContainer: attribute container.
        """
        lookup_type = container_type.lower()
        first_key = f"{lookup_type:s}.0".encode("utf8")
        last_key = f"{lookup_type:s}.:".encode("utf8")

        for key, value in self._leveldb_database.RangeIter(
            key_from=first_key, key_to=last_key
        ):
            json_string = value.decode("utf8")
            json_dict = json.loads(json_string)

            container = self._json_serializer.ConvertJSONToAttributeContainer(json_dict)
            if container.MatchesExpression(filter_ast):
                key = key.decode("utf8")
                identifier = containers_interface.AttributeContainerIdentifier()
                identifier.CopyFromString(key)

                container.SetIdentifier(identifier)
                yield container

    def _GetNumberOfAttributeContainerKeys(self, container_type):
        """Retrieves the number of attribute container keys.

        Args:
          container_type (str): attribute container type.

        Returns:
          int: the number of keys of a specified attribute container type.
        """
        lookup_type = container_type.lower()
        first_key = f"{lookup_type:s}.0".encode("utf8")
        last_key = f"{lookup_type:s}.:".encode("utf8")

        return sum(
            1
            for _ in self._leveldb_database.RangeIter(
                key_from=first_key, key_to=last_key, include_value=False
            )
        )

    def _RaiseIfNotReadable(self):
        """Raises if the attribute container store is not readable.

        Raises:
          OSError: when the attribute container store is closed.
        """
        if not self._is_open:
            raise OSError("Unable to read from closed attribute container store.")

    def _RaiseIfNotWritable(self):
        """Raises if the attribute container store is not writable.

        Raises:
          OSError: when the attribute container store is closed or read-only.
        """
        if not self._is_open:
            raise OSError("Unable to write to closed attribute container store.")

        if self._read_only:
            raise OSError("Unable to write to read-only attribute container store.")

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

        key = f"{lookup_type:s}.{identifier.sequence_number:d}".encode("utf8")

        try:
            self._leveldb_database.Get(key)
        except KeyError as exception:
            identifier_string = identifier.CopyToString()
            raise OSError(
                f"Missing attribute container: {container.CONTAINER_TYPE:s} with "
                f"identifier: {identifier_string!s}"
            ) from exception

        json_dict = self._json_serializer.ConvertAttributeContainerToJSON(container)
        json_string = json.dumps(json_dict)
        value = json_string.encode("utf8")

        self._leveldb_database.Put(key=key, value=value)

        self._CacheAttributeContainerByIndex(container, identifier.sequence_number - 1)

    def _WriteNewAttributeContainer(self, container):
        """Writes a new attribute container to the store.

        Args:
          container (AttributeContainer): attribute container.
        """
        next_sequence_number = self._GetAttributeContainerNextSequenceNumber(
            container.CONTAINER_TYPE
        )

        identifier = containers_interface.AttributeContainerIdentifier(
            name=container.CONTAINER_TYPE, sequence_number=next_sequence_number
        )
        container.SetIdentifier(identifier)

        lookup_type = container.CONTAINER_TYPE.lower()
        key = f"{lookup_type:s}.{next_sequence_number:d}".encode("utf8")

        json_dict = self._json_serializer.ConvertAttributeContainerToJSON(container)
        json_string = json.dumps(json_dict)
        value = json_string.encode("utf8")

        self._leveldb_database.Put(key=key, value=value)

        self._CacheAttributeContainerByIndex(container, next_sequence_number - 1)

    def Close(self):
        """Closes the file.

        Raises:
          OSError: if the attribute container store is already closed.
        """
        if not self._is_open:
            raise OSError("Attribute container store already closed.")

        self._leveldb_database = None
        self._attribute_container_cache.clear()
        self._attribute_container_sequence_numbers.clear()
        self._is_open = False
        self._read_only = True

    def GetAttributeContainerByIdentifier(self, container_type, identifier):
        """Retrieves a specific type of container with a specific identifier.

        Args:
          container_type (str): container type.
          identifier (AttributeContainerIdentifier): attribute container identifier.

        Returns:
          AttributeContainer: attribute container or None if not available.

        Raises:
          OSError: if the attribute container store cannot be read from.
        """
        self._RaiseIfNotReadable()

        if (
            not identifier
            or not identifier.name
            or identifier.name.lower() != container_type.lower()
            or identifier.sequence_number is None
        ):
            return None

        return self.GetAttributeContainerByIndex(
            container_type, identifier.sequence_number - 1
        )

    def GetAttributeContainerByIndex(self, container_type, index):
        """Retrieves a specific attribute container.

        Args:
          container_type (str): attribute container type.
          index (int): attribute container index.

        Returns:
          AttributeContainer: attribute container or None if not available.

        Raises:
          OSError: if the attribute container store cannot be read from.
        """
        self._RaiseIfNotReadable()

        if index < 0:
            return None

        container = self._GetCachedAttributeContainer(container_type, index)
        if container:
            return container

        sequence_number = index + 1
        lookup_type = container_type.lower()
        key = f"{lookup_type:s}.{sequence_number:d}".encode("utf8")

        try:
            value = self._leveldb_database.Get(key)
        except KeyError:
            return None

        json_string = value.decode("utf8")
        json_dict = json.loads(json_string)

        container = self._json_serializer.ConvertJSONToAttributeContainer(json_dict)

        identifier = containers_interface.AttributeContainerIdentifier(
            name=container_type, sequence_number=sequence_number
        )
        container.SetIdentifier(identifier)

        self._CacheAttributeContainerByIndex(container, index)
        return container

    def GetAttributeContainers(self, container_type, filter_expression=None):
        """Retrieves a specific type of attribute containers.

        Args:
          container_type (str): attribute container type.
          filter_expression (Optional[str]): expression to filter the resulting
              attribute containers by.

        Returns:
          generator(AttributeContainer): attribute container generator.

        Raises:
          OSError: if the attribute container store cannot be read from.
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
        return self._attribute_container_sequence_numbers[container_type.lower()]

    def HasAttributeContainers(self, container_type):
        """Determines if a store contains a specific type of attribute container.

        Args:
          container_type (str): attribute container type.

        Returns:
          bool: True if the store contains the specified type of attribute
              containers.
        """
        return self._attribute_container_sequence_numbers[container_type.lower()] > 0

    def Open(self, path=None, read_only=True, **unused_kwargs):
        """Opens the store.

        Args:
          path (Optional[str]): path to the attribute container store.
          read_only (Optional[bool]): True if the store should be opened in
              read-only mode.

        Raises:
          OSError: if the attribute container store is already opened or if
              the database cannot be connected.
          ValueError: if path is missing.
        """
        if self._is_open:
            raise OSError("Attribute container store already opened.")

        if not path:
            raise ValueError("Missing path.")

        path = os.path.abspath(path)

        try:
            # pylint: disable=c-extension-no-member
            self._leveldb_database = leveldb.LevelDB(
                path, create_if_missing=not read_only
            )
        except (
            leveldb.LevelDBError
        ) as exception:  # pylint: disable=c-extension-no-member
            raise OSError(
                f"Unable to open attribute container store with error: {exception!s}"
            ) from exception

        self._is_open = True
        self._read_only = read_only

        # TODO: read metadata.

        # Initialize next_sequence_number based on the file contents so that
        # AttributeContainerIdentifier points to the correct attribute container.
        for container_type in self._containers_manager.GetContainerTypes():
            next_sequence_number = self._GetNumberOfAttributeContainerKeys(
                container_type
            )
            self._SetAttributeContainerNextSequenceNumber(
                container_type, next_sequence_number
            )
