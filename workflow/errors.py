"""A keretrendszer hibatípusai.

Szándékosan két nagy csoportra bomlanak:

* *definíciós* hibák (``DefinitionError``) -- ezek indulás/összeállítás idején
  derülnek ki, tehát soha nem futásidőben robbannak;
* *futásidejű* hibák -- ezek a motor normál működésének részei (ütközés,
  ismeretlen esemény), ezért külön kezelhetők.
"""

from __future__ import annotations


class WorkflowError(Exception):
    """Minden keretrendszer-hiba őse."""


class DefinitionError(WorkflowError):
    """Hibás állapotgép-definíció (összeállításkor derül ki)."""


class IllegalTransitionError(WorkflowError):
    """Az adott állapotban az esemény nem értelmezhető."""

    def __init__(self, workflow: str, state: str, event: str) -> None:
        super().__init__(
            f"'{workflow}' workflow '{state}' állapotában nincs átmenet a(z) "
            f"'{event}' eseményre"
        )
        self.workflow = workflow
        self.state = state
        self.event = event


class ConcurrencyError(WorkflowError):
    """Optimista zárolás ütközött: a futás közben módosult."""


class RunNotFoundError(WorkflowError):
    """Nincs ilyen azonosítójú futás."""


class UnknownWorkflowError(WorkflowError):
    """A motor nem ismeri ezt a workflow-t (nincs regisztrálva)."""
