"""Public package namespace for SnapFlow.

This module re-exports the `pipeline` API so downstream projects can
import from `snapflow` while preserving backward compatibility with
existing `pipeline` imports.
"""

from pipeline import *  # noqa: F401,F403
