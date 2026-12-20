"""The attribute container store interface."""

import abc
import ast
import collections

from acstore.containers import manager as containers_manager


class AttributeSerializer:
    """Attribute serializer."""

    @abc.abstractmethod
    def DeserializeValue(self, value):
        """Deserializes a value.

        Args:
          value (object): serialized value.

        Returns:
          object: runtime value.
        """

    @abc.abstractmethod
    def SerializeValue(self, value):
        """Serializes a value.

        Args:
          value (object): runtime value.

        Returns:
          object: serialized value.
        """


class AttributeContainerStore:
    """Interface of an attribute container store.

    Attributes:
      format_version (int): storage format version.
    """

    def __init__(self):
        """Initializes an attribute container store."""
        super().__init__()
        self._attribute_container_sequence_numbers = collections.Counter()
        self._containers_manager = containers_manager.AttributeContainersManager
        self._storage_profiler = None

        self.format_version = None

    def _GetAttributeContainerNextSequenceNumber(self, container_type):
        """Retrieves the next sequence number of an attribute container.

        Args:
          container_type (str): attribute container type.

        Returns:
          int: next sequence number.
        """
        lookup_type = container_type.lower()
        self._attribute_container_sequence_numbers[lookup_type] += 1
        return self._attribute_container_sequence_numbers[lookup_type]

    def _GetAttributeContainerSchema(self, container_type):
        """Retrieves the schema of an attribute container.

        Args:
          container_type (str): attribute container type.

        Returns:
          dict[str, str]: attribute container schema or an empty dictionary if
              no schema available.
        """
        try:
            schema = self._containers_manager.GetSchema(container_type)
        except ValueError:
            schema = {}

        return schema

    def _IsValidContainerIdentifier(self, container_type, identifier):
        """Determines if an identifier is valid for a container type.

        Args:
          container_type (str): attribute container type.
          identifier (AttributeContainerIdentifier): attribute container
              identifier.

        Returns:
          bool: True if the identifier matches the container type and has a
              sequence number.
        """
        return bool(
            identifier
            and identifier.name
            and identifier.name.lower() == container_type.lower()
            and identifier.sequence_number is not None
        )

    def _ParseFilterExpression(self, filter_expression):
        """Parses and validates a filter expression.

        Args:
          filter_expression (Optional[str]): expression to filter attribute
              containers by.

        Returns:
          ast.AST: parsed filter expression AST or None if empty.

        Raises:
          TypeError: if the filter expression is not supported.
        """
        if not filter_expression:
            return None

        filter_ast = ast.parse(filter_expression, mode="eval").body
        if not isinstance(filter_ast, (ast.BoolOp, ast.Compare)):
            raise TypeError(filter_ast)

        return filter_ast

    @abc.abstractmethod
    def _RaiseIfNotReadable(self):
        """Raises if the store is not readable.

        Raises:
          OSError: if the store cannot be read from.
        """

    @abc.abstractmethod
    def _RaiseIfNotWritable(self):
        """Raises if the store is not writable.

        Raises:
          OSError: if the store cannot be written to.
        """

    def _SetAttributeContainerNextSequenceNumber(
        self, container_type, next_sequence_number
    ):
        """Sets the next sequence number of an attribute container.

        Args:
          container_type (str): attribute container type.
          next_sequence_number (int): next sequence number.
        """
        self._attribute_container_sequence_numbers[container_type.lower()] = (
            next_sequence_number
        )

    @abc.abstractmethod
    def _WriteExistingAttributeContainer(self, container):
        """Writes an existing attribute container to the store.

        Args:
          container (AttributeContainer): attribute container.
        """

    @abc.abstractmethod
    def _WriteNewAttributeContainer(self, container):
        """Writes a new attribute container to the store.

        Args:
          container (AttributeContainer): attribute container.
        """

    def AddAttributeContainer(self, container):
        """Adds a new attribute container.

        Args:
          container (AttributeContainer): attribute container.

        Raises:
          OSError: if the store cannot be written to.
        """
        self._RaiseIfNotWritable()
        self._WriteNewAttributeContainer(container)

    @abc.abstractmethod
    def Close(self):
        """Closes the store."""

    @abc.abstractmethod
    def GetAttributeContainerByIdentifier(self, container_type, identifier):
        """Retrieves a specific type of container with a specific identifier.

        Args:
          container_type (str): container type.
          identifier (AttributeContainerIdentifier): attribute container identifier.

        Returns:
          AttributeContainer: attribute container or None if not available.
        """

    @abc.abstractmethod
    def GetAttributeContainerByIndex(self, container_type, index):
        """Retrieves a specific attribute container.

        Args:
          container_type (str): attribute container type.
          index (int): attribute container index.

        Returns:
          AttributeContainer: attribute container or None if not available.
        """

    @abc.abstractmethod
    def GetAttributeContainers(self, container_type, filter_expression=None):
        """Retrieves a specific type of attribute containers.

        Args:
          container_type (str): attribute container type.
          filter_expression (Optional[str]): expression to filter the resulting
              attribute containers by.

        Returns:
          generator(AttributeContainer): attribute container generator.
        """

    @abc.abstractmethod
    def GetNumberOfAttributeContainers(self, container_type):
        """Retrieves the number of a specific type of attribute containers.

        Args:
          container_type (str): attribute container type.

        Returns:
          int: the number of containers of a specified type.
        """

    @abc.abstractmethod
    def HasAttributeContainers(self, container_type):
        """Determines if a store contains a specific type of attribute container.

        Args:
          container_type (str): attribute container type.

        Returns:
          bool: True if the store contains the specified type of attribute
              containers.
        """

    @abc.abstractmethod
    def Open(self, **kwargs):
        """Opens the store."""

    def SetStorageProfiler(self, storage_profiler):
        """Sets the storage profiler.

        Args:
          storage_profiler (StorageProfiler): storage profiler.
        """
        self._storage_profiler = storage_profiler

    def UpdateAttributeContainer(self, container):
        """Updates an existing attribute container.

        Args:
          container (AttributeContainer): attribute container.

        Raises:
          OSError: if the store cannot be written to.
        """
        self._RaiseIfNotWritable()
        self._WriteExistingAttributeContainer(container)


class AttributeContainerStoreWithReadCache(AttributeContainerStore):
    """Interface of an attribute container store with read cache.

    Attributes:
      format_version (int): storage format version.
    """

    # pylint: disable=abstract-method

    # The earliest format version, stored in-file, that this class
    # is able to append (write).
    _APPEND_COMPATIBLE_FORMAT_VERSION = 20230312

    _FORMAT_VERSION = 20230312

    # The maximum number of cached attribute containers
    _MAXIMUM_CACHED_CONTAINERS = 32 * 1024

    # The earliest format version, stored in-file, that this class
    # is able to read.
    _READ_COMPATIBLE_FORMAT_VERSION = 20230312

    # The earliest format version, stored in-file, that this class
    # is able to upgrade (write new format features).
    _UPGRADE_COMPATIBLE_FORMAT_VERSION = 20230312

    def __init__(self):
        """Initializes an attribute container store with read cache."""
        super().__init__()
        self._attribute_container_cache = collections.OrderedDict()
        self._copy_cached_containers = True

    def _CacheAttributeContainerByIndex(self, attribute_container, index):
        """Caches a specific attribute container.

        The attribute container is copied, so that changes made by the caller do not
        affect the cache, unless the store is read-only.

        Args:
          attribute_container (AttributeContainer): attribute container.
          index (int): attribute container index.
        """
        if self._copy_cached_containers:
            attribute_container = attribute_container.Copy()

        container_type = attribute_container.CONTAINER_TYPE.lower()
        lookup_key = f"{container_type:s}.{index:d}"
        if (
            lookup_key not in self._attribute_container_cache
            and len(self._attribute_container_cache) >= self._MAXIMUM_CACHED_CONTAINERS
        ):
            self._attribute_container_cache.popitem(last=True)

        self._attribute_container_cache[lookup_key] = attribute_container
        self._attribute_container_cache.move_to_end(lookup_key, last=False)

    @classmethod
    def _CheckStorageMetadata(cls, metadata_values, check_readable_only=False):
        """Checks the storage metadata.

        Args:
          metadata_values (dict[str, str]): metadata values per key.
          check_readable_only (Optional[bool]): whether the store should only be
              checked to see if it can be read. If False, the store will be checked
              to see if it can be read and written to.

        Raises:
          OSError: if the storage metadata is not supported.
        """
        format_version = metadata_values.get("format_version")

        if not format_version:
            raise OSError("Missing format version.")

        try:
            format_version = int(format_version, 10)
        except (TypeError, ValueError) as exception:
            raise OSError(f"Invalid format version: {format_version!s}") from exception

        if (
            not check_readable_only
            and format_version < cls._APPEND_COMPATIBLE_FORMAT_VERSION
        ):
            raise OSError(
                f"Format version: {format_version:d} is too old and can no longer "
                f"be written, minimum supported version: "
                f"{cls._APPEND_COMPATIBLE_FORMAT_VERSION:d}"
            )

        if format_version < cls._READ_COMPATIBLE_FORMAT_VERSION:
            raise OSError(
                f"Format version: {format_version:d} is too old and can no longer "
                f"be read, minimum supported version: "
                f"{cls._READ_COMPATIBLE_FORMAT_VERSION:d}"
            )

        if format_version > cls._FORMAT_VERSION:
            raise OSError(
                f"Format version: {format_version:d} is too new and not yet "
                f"supported, maximum supported version: {cls._FORMAT_VERSION:d}"
            )

        serialization_format = metadata_values.get("serialization_format")
        if serialization_format != "json":
            raise OSError(f"Unsupported serialization format: {serialization_format!s}")

        # Ensure format_version is an integer.
        metadata_values["format_version"] = format_version

    def _GetCachedAttributeContainer(self, container_type, index):
        """Retrieves a specific cached attribute container.

        The attribute container is copied, so that changes made by the caller do not
        affect the cache, unless the store is read-only.

        Args:
          container_type (str): attribute container type.
          index (int): attribute container index.

        Returns:
          AttributeContainer: attribute container or None if not available.
        """
        lookup_type = container_type.lower()
        lookup_key = f"{lookup_type:s}.{index:d}"
        attribute_container = self._attribute_container_cache.get(lookup_key)
        if attribute_container:
            self._attribute_container_cache.move_to_end(lookup_key, last=False)
            if self._copy_cached_containers:
                attribute_container = attribute_container.Copy()

            return attribute_container

        return None
