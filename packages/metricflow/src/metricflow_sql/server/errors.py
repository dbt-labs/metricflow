from __future__ import annotations

import logging

logger = logging.getLogger(__name__)


class UserError(Exception):
    """The query's fault: reported to the client and logged at INFO. Subclasses keep constructor
    args in `args` so they pickle."""
