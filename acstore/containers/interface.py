"""The attribute container interface."""

import ast
import copy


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

    def __deepcopy__(self, memo):
        """Creates a deep copy.

        Args:
          memo (dict[int, object]): objects that already have been copied.

        Returns:
          AttributeContainerIdentifier: copy of the identifier.
        """
        identifier = self.__class__(
            name=self.name, sequence_number=self.sequence_number
        )
        memo[id(self)] = identifier
        return identifier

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

    _MISSING_ATTRIBUTE = object()

    # Types of attribute values that do not need to be copied by a deep copy.
    _IMMUTABLE_TYPES = frozenset([bool, bytes, float, int, str, type(None)])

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

    def __deepcopy__(self, memo):
        """Creates a deep copy.

        This does the same as the default deep copy, but is faster since values of
        immutable types are not copied individually.

        Args:
          memo (dict[int, object]): objects that already have been copied.

        Returns:
          AttributeContainer: copy of the attribute container.
        """
        container = self.__class__.__new__(self.__class__)
        memo[id(self)] = container

        attributes = container.__dict__
        for name, value in self.__dict__.items():
            if value.__class__ not in self._IMMUTABLE_TYPES:
                value = copy.deepcopy(value, memo)

            attributes[name] = value

        return container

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
                    attribute_value = sorted(attribute_value.items())

                elif isinstance(attribute_value, set):
                    attribute_value = sorted(attribute_value)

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
