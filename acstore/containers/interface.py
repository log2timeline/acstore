"""The attribute container interface."""

import ast
import copy
import functools


class AttributeContainerIdentifier:
    """The attribute container identifier.

    The identifier is used to uniquely identify attribute containers.
    The value should be unique relative to an attribute container store.

    Attributes:
      name (str): name of the table (attribute container).
      sequence_number (int): sequence number of the attribute container.
    """

    def __init__(self, name=None, sequence_number=None):
        """Initializes an attribute container identifier.

        Args:
          name (Optional[str]): name of the table (attribute container).
          sequence_number (Optional[int]): sequence number of the attribute
              container.
        """
        super().__init__()
        self.name = name
        self.sequence_number = sequence_number

    def CopyFromString(self, identifier_string):
        """Copies the identifier from a string representation.

        Args:
          identifier_string (str): string representation.
        """
        self.name, sequence_number = identifier_string.split(".")
        self.sequence_number = int(sequence_number, 10)

    def CopyToString(self):
        """Copies the identifier to a string representation.

        Returns:
          str: unique identifier or None.
        """
        if self.name is not None and self.sequence_number is not None:
            return f"{self.name:s}.{self.sequence_number:d}"

        return None


class AttributeContainer:
    """The attribute container interface.

    This is the base class for those objects that exist primarily as a container of
    attributes with basic accessors and mutators.

    The CONTAINER_TYPE class attribute contains a string that identifies the container
    type, for example the container type "event" identifies an event object.

    Attributes are public class members of a serializable type. Protected and private
    class members are not to be serialized, with the exception of those defined in
    _SERIALIZABLE_PROTECTED_ATTRIBUTES.
    """

    CONTAINER_TYPE = None

    _BOOLEAN_OPERATORS = {ast.And: all, ast.Or: any}

    _COMPARE_OPERATORS = {
        ast.Eq: lambda left, right: left == right,
        ast.NotEq: lambda left, right: left != right,
    }

    _IMMUTABLE_TYPES = frozenset(
        (type(None), bool, int, float, complex, str, bytes, frozenset, range)
    )

    _MISSING_ATTRIBUTE = object()

    _OBJECT_GETSTATE = getattr(object, "__getstate__", None)

    # Names of protected attributes, those with a leading underscore, that
    # should be serialized.
    _SERIALIZABLE_PROTECTED_ATTRIBUTES = []

    _UNARY_OPERATORS = {
        ast.UAdd: lambda value: +value,
        ast.USub: lambda value: -value,
    }

    def __init__(self):
        """Initializes an attribute container."""
        super().__init__()
        self._identifier = AttributeContainerIdentifier(
            name=self.CONTAINER_TYPE, sequence_number=id(self)
        )

    @classmethod
    def _CopyValue(cls, value, memo):
        """Deep-copies a value using fast paths for common attribute types.

        Args:
          value (object): value to copy.
          memo (dict[int, object]): memo dictionary mapping original object ids to
              their copies.

        Returns:
          object: isolated deep copy of value.
        """
        immutable_types = cls._IMMUTABLE_TYPES
        value_type = type(value)
        if value_type in immutable_types:
            return value

        if value_type is AttributeContainerIdentifier:
            copied_identifier = AttributeContainerIdentifier.__new__(
                AttributeContainerIdentifier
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
                item if type(item) in immutable_types else cls._CopyValue(item, memo)
                for item in value
            )
            return copied_list

        if value_type is tuple:
            if all(type(item) in immutable_types for item in value):
                return value
            copied_tuple = tuple(cls._CopyValue(item, memo) for item in value)
            memo[object_id] = copied_tuple
            return copied_tuple

        if value_type is dict:
            copied_dict = {}
            memo[object_id] = copied_dict
            for key, item_value in value.items():
                copied_key = (
                    key if type(key) in immutable_types else cls._CopyValue(key, memo)
                )
                copied_value = (
                    item_value
                    if type(item_value) in immutable_types
                    else cls._CopyValue(item_value, memo)
                )
                copied_dict[copied_key] = copied_value
            return copied_dict

        if value_type is set:
            copied_set = {
                item if type(item) in immutable_types else cls._CopyValue(item, memo)
                for item in value
            }
            memo[object_id] = copied_set
            return copied_set

        if cls._IsPlainDictType(value_type):
            copied_object = value_type.__new__(value_type)
            memo[object_id] = copied_object
            copied_dict = copied_object.__dict__
            for attribute_name, attribute_value in value.__dict__.items():
                if type(attribute_value) in immutable_types:
                    copied_dict[attribute_name] = attribute_value
                else:
                    copied_dict[attribute_name] = cls._CopyValue(attribute_value, memo)
            return copied_object

        return copy.deepcopy(value, memo)

    def _EvaluateExpressionBool(self, ast_node, namespace):
        """Evaluates an AST expression node as a boolean.

        Args:
          ast_node (ast.AST): AST node to evaluate.
          namespace (dict[str, object]): attribute values per name.

        Returns:
          bool: boolean evaluation result.
        """
        value = self._EvaluateExpressionNode(ast_node, namespace)
        if value is self._MISSING_ATTRIBUTE:
            return False

        return bool(value)

    def _EvaluateExpressionNode(self, ast_node, namespace):
        """Evaluates a restricted AST expression node against attributes.

        Args:
          ast_node (ast.AST): AST node to evaluate.
          namespace (dict[str, object]): attribute values per name.

        Returns:
          object: evaluated value or _MISSING_ATTRIBUTE if an attribute is unset.

        Raises:
          TypeError: if the AST node type is not supported.
        """
        if isinstance(ast_node, ast.BoolOp):
            operator = self._BOOLEAN_OPERATORS.get(type(ast_node.op))
            if operator is None:
                raise TypeError(ast_node)

            for value in ast_node.values:
                if not isinstance(value, (ast.BoolOp, ast.Compare)):
                    raise TypeError(value)

            return operator(
                self._EvaluateExpressionBool(value, namespace)
                for value in ast_node.values
            )

        if isinstance(ast_node, ast.Compare):
            if len(ast_node.ops) != 1 or len(ast_node.comparators) != 1:
                raise TypeError(ast_node)

            operator = self._COMPARE_OPERATORS.get(type(ast_node.ops[0]))
            if operator is None:
                raise TypeError(ast_node)

            left_value = self._EvaluateExpressionNode(ast_node.left, namespace)
            right_value = self._EvaluateExpressionNode(
                ast_node.comparators[0], namespace
            )
            if (
                left_value is self._MISSING_ATTRIBUTE
                or right_value is self._MISSING_ATTRIBUTE
            ):
                return False

            return operator(left_value, right_value)

        if isinstance(ast_node, ast.Constant):
            return ast_node.value

        if isinstance(ast_node, ast.Name):
            return namespace.get(ast_node.id, self._MISSING_ATTRIBUTE)

        if isinstance(ast_node, ast.UnaryOp):
            operator = self._UNARY_OPERATORS.get(type(ast_node.op))
            operand = ast_node.operand
            if (
                operator is None
                or not isinstance(operand, ast.Constant)
                or isinstance(operand.value, bool)
                or not isinstance(operand.value, (int, float))
            ):
                raise TypeError(ast_node)

            return operator(operand.value)

        raise TypeError(ast_node)

    @staticmethod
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
        if (
            getattr(value_type, "__getstate__", None)
            is not AttributeContainer._OBJECT_GETSTATE
        ):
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

    def Copy(self):
        """Creates an isolated deep copy of the attribute container.

        Returns:
          AttributeContainer: deep copy of the attribute container.
        """
        container_type = type(self)
        if not self._IsPlainDictType(container_type):
            return copy.deepcopy(self)

        immutable_types = self._IMMUTABLE_TYPES
        copied_container = container_type.__new__(container_type)
        copied_dict = copied_container.__dict__
        memo = None
        for attribute_name, attribute_value in self.__dict__.items():
            value_type = type(attribute_value)
            if value_type in immutable_types:
                copied_dict[attribute_name] = attribute_value
            elif value_type is AttributeContainerIdentifier:
                copied_identifier = AttributeContainerIdentifier.__new__(
                    AttributeContainerIdentifier
                )
                copied_identifier.name = attribute_value.name
                copied_identifier.sequence_number = attribute_value.sequence_number
                copied_dict[attribute_name] = copied_identifier
            else:
                if memo is None:
                    memo = {id(self): copied_container}
                copied_dict[attribute_name] = self._CopyValue(attribute_value, memo)

        return copied_container

    def CopyFromDict(self, attributes):
        """Copies the attribute container from a dictionary.

        Args:
          attributes (dict[str, object]): attribute values per name.
        """
        for attribute_name, attribute_value in attributes.items():
            # Not using startswith to improve performance.
            if attribute_name and (
                attribute_name[0] != "_"
                or attribute_name in self._SERIALIZABLE_PROTECTED_ATTRIBUTES
            ):
                self.__dict__[attribute_name] = attribute_value

    def CopyToDict(self):
        """Copies the attribute container to a dictionary.

        Returns:
          dict[str, object]: attribute values per name.
        """
        return dict(self.GetAttributes())

    def GetAttributeNames(self):
        """Retrieves the names of all attributes.

        Returns:
          list[str]: attribute names.
        """
        attribute_names = list(self._SERIALIZABLE_PROTECTED_ATTRIBUTES)
        for attribute_name in self.__dict__:
            # Not using startswith to improve performance.
            if attribute_name[0] != "_":
                attribute_names.append(attribute_name)

        return attribute_names

    def GetAttributes(self):
        """Retrieves the attribute names and values.

        Attributes that are set to None are ignored.

        Yields:
          tuple[str, object]: attribute name and value.
        """
        for attribute_name, attribute_value in self.__dict__.items():
            # Not using startswith to improve performance.
            if attribute_value is not None and (
                attribute_name[0] != "_"
                or attribute_name in self._SERIALIZABLE_PROTECTED_ATTRIBUTES
            ):
                yield attribute_name, attribute_value

    def GetAttributeValuesHash(self):
        """Retrieves a comparable string of the attribute values.

        Returns:
          int: hash of comparable string of the attribute values.
        """
        return hash(self.GetAttributeValuesString())

    def GetAttributeValuesString(self):
        """Retrieves a comparable string of the attribute values.

        Returns:
          str: comparable string of the attribute values.
        """
        attributes = []
        for attribute_name, attribute_value in sorted(self.__dict__.items()):
            # Not using startswith to improve performance.
            if attribute_value is not None and (
                attribute_name[0] != "_"
                or attribute_name in self._SERIALIZABLE_PROTECTED_ATTRIBUTES
            ):
                if isinstance(attribute_value, dict):
                    try:
                        attribute_value = sorted(attribute_value.items())
                    except TypeError:
                        attribute_value = sorted(
                            attribute_value.items(),
                            key=lambda item: (type(item[0]).__name__, str(item[0])),
                        )

                elif isinstance(attribute_value, set):
                    try:
                        attribute_value = sorted(attribute_value)
                    except TypeError:
                        attribute_value = sorted(
                            attribute_value,
                            key=lambda item: (type(item).__name__, str(item)),
                        )

                elif isinstance(attribute_value, bytes):
                    attribute_value = repr(attribute_value)

                attributes.append(f"{attribute_name:s}: {attribute_value!s}")

        return ", ".join(attributes)

    def GetIdentifier(self):
        """Retrieves the identifier.

        The identifier is a storage specific value that should not be serialized.

        Returns:
          AttributeContainerIdentifier: a unique identifier for the container.
        """
        return self._identifier

    def MatchesExpression(self, expression):
        """Determines if an attribute container matches the expression.

        Args:
          expression (ast.AST|str): expression.

        Returns:
          bool: True if the attribute container matches the expression, False
              otherwise.

        Raises:
          TypeError: if the expression contains an unsupported AST node.
        """
        if not expression:
            return True

        if isinstance(expression, str):
            ast_node = ast.parse(expression, mode="eval").body
        elif isinstance(expression, ast.Expression):
            ast_node = expression.body
        elif isinstance(expression, ast.AST):
            ast_node = expression
        else:
            raise TypeError(expression)

        namespace = {}
        for attribute_name, attribute_value in self.__dict__.items():
            # Not using startswith to improve performance.
            if attribute_value is not None and (
                attribute_name[0] != "_"
                or attribute_name in self._SERIALIZABLE_PROTECTED_ATTRIBUTES
            ):
                if isinstance(attribute_value, AttributeContainerIdentifier):
                    attribute_value = attribute_value.CopyToString()

                namespace[attribute_name] = attribute_value

        return self._EvaluateExpressionBool(ast_node, namespace)

    def SetIdentifier(self, identifier):
        """Sets the identifier.

        The identifier is a storage specific value that should not be serialized.

        Args:
          identifier (AttributeContainerIdentifier): identifier.
        """
        self._identifier = identifier
