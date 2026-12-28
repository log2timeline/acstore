"""The attribute container store interface."""

import abc
import collections
import copy
import functools

from acstore.containers import interface as containers_interface
from acstore.containers import manager as containers_manager

_IMMUTABLE_TYPES = frozenset(
    (type(None), bool, int, float, complex, str, bytes, frozenset, range)
)
_OBJECT_GETSTATE = getattr(object, "__getstate__", None)


@functools.lru_cache(maxsize=512)
def _IsPlainDictType(value_type):
    """Determines if a type can be cloned by copying its __dict__ directly.

    Args:
      value_type (type): type to inspect.

    Returns:
      bool: True if instances have only __dict__ state and no custom copy or
          serialization hooks.
    """
    if value_type.__new__ is not object.__new__:
        return False
    if value_type.__reduce__ is not object.__reduce__:
        return False
    if value_type.__reduce_ex__ is not object.__reduce_ex__:
        return False
    if getattr(value_type, "__getstate__", None) is not _OBJECT_GETSTATE:
        return False
    if (
        hasattr(value_type, "__deepcopy__")
        or hasattr(value_type, "__copy__")
        or hasattr(value_type, "__setstate__")
    ):
        return False
    for base in value_type.__mro__:
        if "__slots__" in base.__dict__:
            return False
    return True


def _CopyValue(value, memo):
    """Deep-copies a value using fast paths for common attribute types.

    Args:
      value (object): value to copy.
      memo (dict[int, object]): memo dictionary mapping original object ids to
          their copies.

    Returns:
      object: isolated deep copy of value.
    """
    value_type = type(value)
    if value_type in _IMMUTABLE_TYPES:
        return value

    if value_type is containers_interface.AttributeContainerIdentifier:
        copied_identifier = containers_interface.AttributeContainerIdentifier.__new__(
            containers_interface.AttributeContainerIdentifier
        )
        copied_identifier.name = value.name
        copied_identifier.sequence_number = value.sequence_number
        return copied_identifier

    object_id = id(value)
    if object_id in memo:
        return memo[object_id]

    if value_type is list:
        copied_list = []
        memo[object_id] = copied_list
        copied_list.extend(
            item if type(item) in _IMMUTABLE_TYPES else _CopyValue(item, memo)
            for item in value
        )
        return copied_list

    if value_type is tuple:
        if all(type(item) in _IMMUTABLE_TYPES for item in value):
            return value
        copied_tuple = tuple(_CopyValue(item, memo) for item in value)
        memo[object_id] = copied_tuple
        return copied_tuple

    if value_type is dict:
        copied_dict = {}
        memo[object_id] = copied_dict
        for key, item_value in value.items():
            copied_key = key if type(key) in _IMMUTABLE_TYPES else _CopyValue(key, memo)
            copied_value = (
                item_value
                if type(item_value) in _IMMUTABLE_TYPES
                else _CopyValue(item_value, memo)
            )
            copied_dict[copied_key] = copied_value
        return copied_dict

    if value_type is set:
        copied_set = {
            item if type(item) in _IMMUTABLE_TYPES else _CopyValue(item, memo)
            for item in value
        }
        memo[object_id] = copied_set
        return copied_set

    if _IsPlainDictType(value_type):
        copied_object = value_type.__new__(value_type)
        memo[object_id] = copied_object
        copied_dict = copied_object.__dict__
        for attribute_name, attribute_value in value.__dict__.items():
            if type(attribute_value) in _IMMUTABLE_TYPES:
                copied_dict[attribute_name] = attribute_value
            else:
                copied_dict[attribute_name] = _CopyValue(attribute_value, memo)
        return copied_object

    return copy.deepcopy(value, memo)


def CopyAttributeContainer(attribute_container):
    """Creates an isolated deep copy of an attribute container.

    Args:
      attribute_container (AttributeContainer): attribute container to copy.

    Returns:
      AttributeContainer: deep copy of the attribute container.
    """
    container_type = type(attribute_container)
    if not _IsPlainDictType(container_type):
        return copy.deepcopy(attribute_container)

    copied_container = container_type.__new__(container_type)
    copied_dict = copied_container.__dict__
    memo = None
    for attribute_name, attribute_value in attribute_container.__dict__.items():
        value_type = type(attribute_value)
        if value_type in _IMMUTABLE_TYPES:
            copied_dict[attribute_name] = attribute_value
        elif value_type is containers_interface.AttributeContainerIdentifier:
            copied_identifier = (
                containers_interface.AttributeContainerIdentifier.__new__(
                    containers_interface.AttributeContainerIdentifier
                )
            )
            copied_identifier.name = attribute_value.name
            copied_identifier.sequence_number = attribute_value.sequence_number
            copied_dict[attribute_name] = copied_identifier
        else:
            if memo is None:
                memo = {id(attribute_container): copied_container}
            copied_dict[attribute_name] = _CopyValue(attribute_value, memo)

    return copied_container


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

    # The maximum number of cached attribute containers
    _MAXIMUM_CACHED_CONTAINERS = 32 * 1024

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
            attribute_container = CopyAttributeContainer(attribute_container)

        container_type = attribute_container.CONTAINER_TYPE.lower()
        lookup_key = f"{container_type:s}.{index:d}"
        if (
            lookup_key not in self._attribute_container_cache
            and len(self._attribute_container_cache) >= self._MAXIMUM_CACHED_CONTAINERS
        ):
            self._attribute_container_cache.popitem(last=True)

        self._attribute_container_cache[lookup_key] = attribute_container
        self._attribute_container_cache.move_to_end(lookup_key, last=False)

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
                attribute_container = CopyAttributeContainer(attribute_container)

            return attribute_container

        return None
