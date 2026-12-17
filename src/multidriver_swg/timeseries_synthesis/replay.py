"""The replay registration point: which handler rebuilds a unit of a given form and arm from a recorded token.

A plan that composes units of some `(form, arm)` pair registers, once, the handler that rebuilds such a unit, so a
stochastic donor token and a conventional pattern token of the same `sampled_components` form reach separate handlers
and never collide. The replay dispatcher looks the handler up through `rebuild_handler` and imports this module and
nothing of the plans that register. A handler rebuilds the unit only: token parsing, donor validation and the
dispatch on the token's terminal kind are the dispatcher's, and this module holds only the table keyed by `(form, arm)`.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

__all__ = [
    "RebuildHandler",
    "ReplayError",
    "rebuild_handler",
    "register_rebuild",
]

RebuildHandler = Callable[..., Any]

_HANDLERS: dict[tuple[str, str], RebuildHandler] = {}


class ReplayError(ValueError):
    """A registration or lookup the replay table refuses; `form` and `arm` name the pair concerned."""

    def __init__(self, form: str, arm: str, message: str) -> None:
        super().__init__(f"form {form!r} arm {arm!r}: {message}")
        self.form = form
        self.arm = arm


def register_rebuild(form: str, arm: str, handler: RebuildHandler) -> None:
    """Register the handler that rebuilds a unit of `form` and `arm`; a second handler for one pair is refused."""
    if (form, arm) in _HANDLERS:
        raise ReplayError(form, arm, "a rebuild handler is already registered")
    _HANDLERS[(form, arm)] = handler


def rebuild_handler(form: str, arm: str) -> RebuildHandler:
    """Return the handler registered for `form` and `arm`; an unregistered pair is refused, naming the form and the arm."""
    try:
        return _HANDLERS[(form, arm)]
    except KeyError:
        raise ReplayError(form, arm, "no rebuild handler is registered") from None
