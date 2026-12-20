"""LevelDB-based attribute container store."""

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

    _METADATA_FORMAT_VERSION_KEY = b"metadata.format_version"
    _METADATA_SERIALIZATION_FORMAT_KEY = b"metadata.serialization_format"

    def __init__(self):
        """Initializes a LevelDB attribute container store."""
        super().__init__()
        self._is_open = False
        self._json_serializer = json_serializer.AttributeContainerJSONSerializer
        self._leveldb_database = None
        self._loaded_container_types = set()
        self._read_only = True

        self.format_version = self._FORMAT_VERSION
        self.serialization_format = "json"

    def _EnsureContainerTypeLoaded(self, container_type):
        """Ensures the sequence number for a container type is initialized.

        Args:
          container_type (str): attribute container type.
        """
        lookup_type = container_type.lower()
        if (
            lookup_type not in self._loaded_container_types
            and lookup_type not in self._attribute_container_sequence_numbers
        ):
            if self._is_open and self._leveldb_database is not None:
                next_sequence_number = self._GetNumberOfAttributeContainerKeys(
                    container_type
                )
                self._SetAttributeContainerNextSequenceNumber(
                    container_type, next_sequence_number
                )
                self._loaded_container_types.add(lookup_type)

    def _GetAttributeContainersWithFilter(self, container_type, filter_ast=None):
        """Retrieves a specific type of attribute containers.

        Args:
          container_type (str): attribute container type.
          filter_ast (Optional[ast.AST]): parsed filter expression AST.

        Yields:
          AttributeContainer: attribute container.

        Raises:
          OSError: if the attribute container store cannot be read from.
        """
        self._EnsureContainerTypeLoaded(container_type)

        lookup_type = container_type.lower()
        number_of_containers = self._attribute_container_sequence_numbers[lookup_type]

        for sequence_number in range(1, number_of_containers + 1):
            key = f"{lookup_type:s}.{sequence_number:d}".encode("utf8")
            value = self._GetKey(key)
            if value is None:
                continue

            json_string = value.decode("utf8")
            json_dict = json.loads(json_string)

            container = self._json_serializer.ConvertJSONToAttributeContainer(json_dict)
            if container.MatchesExpression(filter_ast):
                identifier = containers_interface.AttributeContainerIdentifier(
                    name=container_type, sequence_number=sequence_number
                )
                container.SetIdentifier(identifier)
                yield container

    def _GetKey(self, key):
        """Retrieves the raw value for a key from LevelDB.

        Args:
          key (bytes): LevelDB key.

        Returns:
          bytes: raw value or None if the key does not exist.

        Raises:
          OSError: if the LevelDB database cannot be read.
        """
        try:
            return self._leveldb_database.Get(key)
        except KeyError:
            return None
        except (
            leveldb.LevelDBError
        ) as exception:  # pylint: disable=c-extension-no-member
            raise OSError(
                f"Unable to read from attribute container store with error: "
                f"{exception!s}"
            ) from exception

    def _GetNumberOfAttributeContainerKeys(self, container_type):
        """Retrieves the number of attribute container keys.

        Args:
          container_type (str): attribute container type.

        Returns:
          int: the number of keys of a specified attribute container type.

        Raises:
          OSError: if the LevelDB database cannot be read.
        """
        lookup_type = container_type.lower()
        first_key = f"{lookup_type:s}.0".encode("utf8")
        last_key = f"{lookup_type:s}.:".encode("utf8")

        try:
            return sum(
                1
                for _ in self._leveldb_database.RangeIter(
                    key_from=first_key, key_to=last_key, include_value=False
                )
            )
        except (
            leveldb.LevelDBError
        ) as exception:  # pylint: disable=c-extension-no-member
            raise OSError(
                f"Unable to read from attribute container store with error: "
                f"{exception!s}"
            ) from exception

    def _HasAnyKeys(self):
        """Determines if the database contains any keys.

        Returns:
          bool: True if the database contains at least one key.

        Raises:
          OSError: if the LevelDB database cannot be read.
        """
        try:
            for _ in self._leveldb_database.RangeIter(include_value=False):
                return True
        except (
            leveldb.LevelDBError
        ) as exception:  # pylint: disable=c-extension-no-member
            raise OSError(
                f"Unable to read from attribute container store with error: "
                f"{exception!s}"
            ) from exception

        return False

    def _PutKey(self, key, value):
        """Writes a raw key and value to LevelDB.

        Args:
          key (bytes): LevelDB key.
          value (bytes): LevelDB value.

        Raises:
          OSError: if the LevelDB database cannot be written to.
        """
        try:
            self._leveldb_database.Put(key=key, value=value)
        except (
            leveldb.LevelDBError
        ) as exception:  # pylint: disable=c-extension-no-member
            raise OSError(
                f"Unable to write to attribute container store with error: "
                f"{exception!s}"
            ) from exception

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

    def _ReadAndCheckStorageMetadata(self, check_readable_only=False):
        """Reads storage metadata and checks that the values are valid.

        Args:
          check_readable_only (Optional[bool]): whether the store should only be
              checked to see if it can be read. If False, the store will be checked
              to see if it can be read and written to.

        Raises:
          OSError: if the storage metadata is missing or unsupported.
        """
        metadata_values = self._ReadMetadata()

        self._CheckStorageMetadata(
            metadata_values, check_readable_only=check_readable_only
        )

        self.format_version = metadata_values["format_version"]
        self.serialization_format = metadata_values["serialization_format"]

    def _ReadMetadata(self):
        """Reads metadata.

        Returns:
          dict[str, str]: metadata values.

        Raises:
          OSError: if the LevelDB database cannot be read.
        """
        metadata_values = {}
        for metadata_name, metadata_key in (
            ("format_version", self._METADATA_FORMAT_VERSION_KEY),
            ("serialization_format", self._METADATA_SERIALIZATION_FORMAT_KEY),
        ):
            value = self._GetKey(metadata_key)
            if value is not None:
                metadata_values[metadata_name] = value.decode("utf8")

        return metadata_values

    def _UpdateStorageMetadataFormatVersion(self):
        """Updates the storage metadata format version.

        Raises:
          OSError: if the LevelDB database cannot be written to.
        """
        if (
            self.format_version >= self._UPGRADE_COMPATIBLE_FORMAT_VERSION
            and self.format_version < self._FORMAT_VERSION
        ):
            format_version_value = f"{self._FORMAT_VERSION:d}".encode("utf8")
            self._PutKey(self._METADATA_FORMAT_VERSION_KEY, format_version_value)
            self.format_version = self._FORMAT_VERSION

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
        if not self._IsValidContainerIdentifier(container.CONTAINER_TYPE, identifier):
            raise OSError(
                f"Missing attribute container: {container.CONTAINER_TYPE:s} with "
                f"identifier: {identifier!s}"
            )

        key = f"{lookup_type:s}.{identifier.sequence_number:d}".encode("utf8")

        if self._GetKey(key) is None:
            identifier_string = identifier.CopyToString()
            raise OSError(
                f"Missing attribute container: {container.CONTAINER_TYPE:s} with "
                f"identifier: {identifier_string!s}"
            )

        json_dict = self._json_serializer.ConvertAttributeContainerToJSON(container)
        json_string = json.dumps(json_dict)
        value = json_string.encode("utf8")

        self._PutKey(key, value)

        self._CacheAttributeContainerByIndex(container, identifier.sequence_number - 1)

    def _WriteMetadata(self):
        """Writes metadata.

        Raises:
          OSError: if the LevelDB database cannot be written to.
        """
        self._PutKey(
            self._METADATA_FORMAT_VERSION_KEY,
            f"{self._FORMAT_VERSION:d}".encode("utf8"),
        )
        self._PutKey(
            self._METADATA_SERIALIZATION_FORMAT_KEY,
            self.serialization_format.encode("utf8"),
        )

    def _WriteNewAttributeContainer(self, container):
        """Writes a new attribute container to the store.

        Args:
          container (AttributeContainer): attribute container.

        Raises:
          OSError: if the LevelDB database cannot be written to.
        """
        json_dict = self._json_serializer.ConvertAttributeContainerToJSON(container)
        json_string = json.dumps(json_dict)
        value = json_string.encode("utf8")

        self._EnsureContainerTypeLoaded(container.CONTAINER_TYPE)

        lookup_type = container.CONTAINER_TYPE.lower()
        next_sequence_number = (
            self._attribute_container_sequence_numbers[lookup_type] + 1
        )
        key = f"{lookup_type:s}.{next_sequence_number:d}".encode("utf8")

        self._PutKey(key, value)

        self._GetAttributeContainerNextSequenceNumber(container.CONTAINER_TYPE)

        identifier = containers_interface.AttributeContainerIdentifier(
            name=container.CONTAINER_TYPE, sequence_number=next_sequence_number
        )
        container.SetIdentifier(identifier)

        self._CacheAttributeContainerByIndex(container, next_sequence_number - 1)

    def Close(self):
        """Closes the file.

        Raises:
          OSError: if the attribute container store is already closed.
        """
        if not self._is_open:
            raise OSError("Attribute container store already closed.")

        self._leveldb_database = None
        self._loaded_container_types.clear()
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

        if not self._IsValidContainerIdentifier(container_type, identifier):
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

        self._EnsureContainerTypeLoaded(container_type)

        if index >= self._attribute_container_sequence_numbers[container_type.lower()]:
            return None

        sequence_number = index + 1
        lookup_type = container_type.lower()
        key = f"{lookup_type:s}.{sequence_number:d}".encode("utf8")

        value = self._GetKey(key)
        if value is None:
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

        filter_ast = self._ParseFilterExpression(filter_expression)

        return self._GetAttributeContainersWithFilter(
            container_type, filter_ast=filter_ast
        )

    def GetNumberOfAttributeContainers(self, container_type):
        """Retrieves the number of a specific type of attribute containers.

        Args:
          container_type (str): attribute container type.

        Returns:
          int: the number of containers of a specified type.

        Raises:
          OSError: if the attribute container store cannot be read from.
        """
        self._RaiseIfNotReadable()
        self._EnsureContainerTypeLoaded(container_type)
        return self._attribute_container_sequence_numbers[container_type.lower()]

    def HasAttributeContainers(self, container_type):
        """Determines if a store contains a specific type of attribute container.

        Args:
          container_type (str): attribute container type.

        Returns:
          bool: True if the store contains the specified type of attribute
              containers.

        Raises:
          OSError: if the attribute container store cannot be read from.
        """
        self._RaiseIfNotReadable()
        self._EnsureContainerTypeLoaded(container_type)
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
            database = leveldb.LevelDB(path, create_if_missing=not read_only)
        except (
            leveldb.LevelDBError
        ) as exception:  # pylint: disable=c-extension-no-member
            raise OSError(
                f"Unable to open attribute container store with error: {exception!s}"
            ) from exception

        try:
            self._leveldb_database = database
            self._read_only = read_only

            if read_only:
                self._ReadAndCheckStorageMetadata(check_readable_only=True)
            else:
                metadata_values = self._ReadMetadata()
                if not metadata_values and not self._HasAnyKeys():
                    self._WriteMetadata()
                else:
                    self._CheckStorageMetadata(
                        metadata_values, check_readable_only=False
                    )
                    self.format_version = metadata_values["format_version"]
                    self.serialization_format = metadata_values["serialization_format"]
                    self._UpdateStorageMetadataFormatVersion()

            # Initialize next_sequence_number based on the file contents so that
            # AttributeContainerIdentifier points to the correct attribute container.
            for container_type in self._containers_manager.GetContainerTypes():
                next_sequence_number = self._GetNumberOfAttributeContainerKeys(
                    container_type
                )
                self._SetAttributeContainerNextSequenceNumber(
                    container_type, next_sequence_number
                )
                self._loaded_container_types.add(container_type.lower())

            self._is_open = True

        finally:
            if not self._is_open:
                self._leveldb_database = None
                self._loaded_container_types.clear()
                self._attribute_container_sequence_numbers.clear()
                self._read_only = True
