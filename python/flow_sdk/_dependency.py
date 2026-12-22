"""Dependency markers: a task parameter default that names an upstream output.

``def consumer(rows: list[dict] = producer.output)`` declares the same data
dependency as ``inputs={"rows": producer}``. ``producer.named_output("slot")``
selects one named output. Type checkers see ``producer.output`` as the
producer's return type; at runtime it is a marker that RustFlow replaces with
the upstream value, and any other use of it raises ``DependencyMarkerError``.
"""

from collections.abc import Callable
from types import MappingProxyType
from typing import Any, Protocol, TypeVar, ParamSpec

P = ParamSpec("P")
R = TypeVar("R", covariant=True)


class DependencyMarkerError(TypeError):
    """A dependency marker was used as a value."""


class DependencyMarker:
    """Default-value marker for one upstream output. Not a value."""

    __slots__ = ("_producer", "_output")

    def __init__(self, producer: Any, output: str | None = None) -> None:
        object.__setattr__(self, "_producer", producer)
        object.__setattr__(self, "_output", output)

    def _label(self) -> str:
        producer = object.__getattribute__(self, "_producer")
        output = object.__getattribute__(self, "_output")
        name = getattr(producer, "__name__", None) or getattr(
            getattr(producer, "__wrapped__", None), "__name__", "task"
        )
        return f"{name}.output" if output is None else f"{name}.named_output({output!r})"

    def __repr__(self) -> str:
        return f"<dependency marker {self._label()}>"

    def _refuse(self, *_: Any, **__: Any) -> Any:
        raise DependencyMarkerError(
            f"{self._label()} is a dependency marker, valid only as a task parameter "
            "default; RustFlow passes the upstream value when it runs the task. Pass "
            "this argument explicitly to call the function directly."
        )

    def __getattr__(self, name: str) -> Any:
        if name.startswith("__") and name.endswith("__"):
            # Protocol probes (copy, pickle, introspection) see a plain object.
            raise AttributeError(name)
        self._refuse()

    def __setattr__(self, name: str, value: Any) -> None:
        self._refuse()

    __delattr__ = __bool__ = __len__ = __iter__ = __reversed__ = __contains__ = _refuse
    __getitem__ = __setitem__ = __delitem__ = __call__ = _refuse
    __int__ = __float__ = __complex__ = __index__ = __round__ = __bytes__ = _refuse
    __lt__ = __le__ = __gt__ = __ge__ = _refuse
    __neg__ = __pos__ = __abs__ = __invert__ = _refuse
    __enter__ = __exit__ = __await__ = __aiter__ = __anext__ = _refuse


for _name in (
    "add", "sub", "mul", "matmul", "truediv", "floordiv", "mod", "divmod", "pow",
    "lshift", "rshift", "and", "xor", "or",
):
    for _form in ("__{}__", "__r{}__", "__i{}__"):
        setattr(DependencyMarker, _form.format(_name), DependencyMarker._refuse)
del _name, _form


class TaskFunction(Protocol[P, R]):
    """Static view of a ``flow_sdk.local`` task: the plain function plus markers.

    ``output`` is typed as the task's return type so a consumer parameter can
    use it as its default without a type error. ``bind`` takes the
    function's own parameters, so a type checker checks the name and type of
    every bound argument against the function's signature.
    """

    __name__: str

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> R: ...

    @property
    def output(self) -> R: ...

    def named_output(self, name: str) -> Any: ...

    def bind(self, *args: P.args, **kwargs: P.kwargs) -> "TaskFunction[..., R]": ...


def _markers(function: Any, producer: Any) -> None:
    function.output = DependencyMarker(producer)

    def named_output(name: str) -> Any:
        if type(name) is not str or not name.isidentifier() or not name.isascii():
            raise ValueError("named_output requires an output name")
        return DependencyMarker(producer, name)

    function.named_output = named_output


def bind(function: Callable[..., Any], arguments: dict[str, Any]) -> Any:
    """One more task backed by ``function``, with some arguments bound.

    At plan time RustFlow reads the ``Name = function.bind(...)`` statement
    itself; at run time the result is a plain callable that calls the
    function with the bound arguments (and any others the caller passes),
    and carries its own ``output`` markers for consumers.
    """
    bound_arguments = dict(arguments)

    def bound(**more: Any) -> Any:
        return function(**{**bound_arguments, **more})

    bound.__name__ = getattr(function, "__name__", "task")
    bound.__doc__ = getattr(function, "__doc__", None)
    bound.__wrapped__ = function  # type: ignore[attr-defined]
    bound.arguments = MappingProxyType(bound_arguments)  # type: ignore[attr-defined]
    _markers(bound, bound)
    return bound


def attach(function: Callable[P, Any]) -> Any:
    """Give a plain task function its ``output`` and ``named_output`` markers
    and its ``bind`` method."""
    _markers(function, function)

    def bind_task(*args: Any, **kwargs: Any) -> Any:
        if args:
            raise TypeError("bind takes keyword arguments: parameter=value")
        return bind(function, kwargs)

    function.bind = bind_task  # type: ignore[attr-defined]
    return function


def marker_parts(value: Any) -> tuple[Any, str | None] | None:
    """``(producer, output)`` for a marker, else ``None``."""
    if type(value) is not DependencyMarker:
        return None
    return (
        object.__getattribute__(value, "_producer"),
        object.__getattribute__(value, "_output"),
    )
