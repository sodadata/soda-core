"""Which distribution registered what, so a span can name the Soda packages whose plugins it ran.

``load_plugins`` sets the distribution of the entry point it is loading. Registrations made meanwhile are tagged with
it. Only ``soda`` and ``soda-*`` distributions are tagged, the set ``soda.packages`` reports, so a user's own
extension package is never named. Nothing registered outside ``load_plugins`` is tagged either.
"""

from __future__ import annotations

import re
from contextlib import contextmanager
from typing import Iterator, Optional

PACKAGES_USED: str = "soda.packages_used"

_loading: Optional[str] = None
_distribution_by_registration: dict[tuple[str, str], str] = {}


def normalized_name(name: str) -> str:
    """A distribution name as pip compares it: lowercase, runs of ``-``, ``_`` and ``.`` as one ``-``."""
    return re.sub(r"[-_.]+", "-", name).lower()


def is_soda_package(normalized: str) -> bool:
    return normalized == "soda" or normalized.startswith("soda-")


@contextmanager
def loading(distribution: Optional[str]) -> Iterator[None]:
    global _loading
    name = normalized_name(distribution) if distribution else None
    previous, _loading = _loading, name if name and is_soda_package(name) else None
    try:
        yield
    finally:
        _loading = previous


def registered(kind: str, name: str) -> None:
    """Tag a registration with the distribution being loaded, if any."""
    if _loading:
        _distribution_by_registration[(kind, name)] = _loading


def used(kind: str, name: str) -> None:
    """Add the distribution that registered ``name`` to the open Soda span's ``soda.packages_used``."""
    distribution = _distribution_by_registration.get((kind, name))
    if distribution is None:
        return
    # Imported here: the registries that call this load before telemetry does.
    from soda_core.telemetry.soda_telemetry import current_soda_span

    span = current_soda_span.get()
    if span is None:
        return
    already = (getattr(span, "attributes", None) or {}).get(PACKAGES_USED, ())
    if distribution not in already:
        span.set_attribute(PACKAGES_USED, sorted({distribution, *already}))
