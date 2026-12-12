"""The replay registration point: which handler rebuilds an event of a given form from a recorded token.

A plan that composes events of some form registers, once, the handler that rebuilds such an event from the outcomes
its token recorded, so rebuilding draws nothing. The replay dispatcher looks the handler up by form name through
`rebuild_handler` and imports this module and nothing of the plans that register. Token dispatch, donor validation
and recomposition of a whole attempt are the dispatcher's; this module holds only the form-to-handler table.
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

_HANDLERS: dict[str, RebuildHandler] = {}


class ReplayError(ValueError):
    """A registration or lookup the replay table refuses; `form` names the form concerned."""

    def __init__(self, form: str, message: str) -> None:
        super().__init__(f"form {form!r}: {message}")
        self.form = form


def register_rebuild(form: str, handler: RebuildHandler) -> None:
    """Register the handler that rebuilds an event of `form`; a second handler for one form is refused."""
    if form in _HANDLERS:
        raise ReplayError(form, "a rebuild handler is already registered")
    _HANDLERS[form] = handler


def rebuild_handler(form: str) -> RebuildHandler:
    """Return the handler registered for `form`; an unregistered form is refused by name."""
    try:
        return _HANDLERS[form]
    except KeyError:
        raise ReplayError(form, "no rebuild handler is registered") from None
