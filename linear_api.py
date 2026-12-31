"""The small part of the Linear API this plugin needs: an OAuth app token (``client_credentials``), GraphQL and pagination.

Standard library only. The calls are blocking, so the adapter runs them in a worker thread. Nothing here logs or raises a credential.
"""

from __future__ import annotations

import http.client
import json
import logging
import re
import socket
import urllib.error
import urllib.parse
import urllib.request
from datetime import UTC, datetime, timedelta
from typing import Any, Callable, Optional

logger = logging.getLogger(__name__)

TOKEN_URL = "https://api.linear.app/oauth/token"
GRAPHQL_URL = "https://api.linear.app/graphql"
USER_AGENT = "hermes-linear-chat/0.2"
MAX_PAGES = 10  # per query and cycle; a flood beyond this is cut (with a warning), not followed forever
OVERLAP = timedelta(minutes=2)  # re-read this much before the cursor; what was handled already is skipped by id
TOKEN_MARGIN = timedelta(seconds=60)
HTTP_TIMEOUT = 30
RATE_LIMIT_WAIT = 60  # seconds, for a rate limit with no readable Retry-After
RATE_LIMIT_CODE = "RATELIMITED"
AUTH_CODES = ("AUTHENTICATION_ERROR",)  # not FORBIDDEN: that is about what was asked, the credentials are good
CONTROL = re.compile(r"[\x00-\x1f\x7f]")


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """urllib would resend the ``Authorization`` header to the redirect target; a 3xx is an error here instead."""

    def redirect_request(self, *args, **kwargs):
        return None


OPENER = urllib.request.build_opener(_NoRedirect)


class SourceError(Exception):
    """A failure that retrying later may fix (rate limit, 5xx, network, odd reply).

    ``nothing_created`` is True only when it is certain that Linear did not act on the request: it refused it with a 4xx and a
    GraphQL error body, the connection was never made, or the request was never sent (no token). A timeout, a dropped connection, a
    5xx or an unreadable reply can all come after Linear acted on a mutation, so they are False: a caller that must not repeat a
    mutation (the reply) treats only True as safe to send again. It is a flag, not the message, that tells them apart."""

    def __init__(self, message: str, retry_after: int = 0, *, nothing_created: bool = False):
        super().__init__(message)
        self.retry_after = retry_after
        self.nothing_created = nothing_created


class LinearAuthError(Exception):
    """Linear refused the app credentials; retrying cannot help."""


def parse_time(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC)


def format_time(moment: datetime) -> str:
    moment = moment.astimezone(UTC)
    return moment.strftime("%Y-%m-%dT%H:%M:%S.") + f"{moment.microsecond // 1000:03d}Z"


def _error_codes(raw: Any) -> list:
    try:
        errors = json.loads(raw).get("errors") or []
        return [str((e.get("extensions") or {}).get("code")) for e in errors if isinstance(e, dict)]
    except (ValueError, AttributeError):
        return []


class LinearClient:
    """Blocking client for the two Linear endpoints. Never puts a credential in an error message."""

    def __init__(self, client_id: str, client_secret: str, opener: Callable[..., Any], now: Callable[[], datetime],
                 scope: str):
        self._id, self._secret, self._open, self._now, self._scope = client_id, client_secret, opener, now, scope
        self._token: Optional[str] = None
        self._expires = datetime.min.replace(tzinfo=UTC)

    def _send(self, url: str, data: bytes, headers: dict, auth_statuses: tuple) -> bytes:
        req = urllib.request.Request(url, data=data, headers={"user-agent": USER_AGENT, **headers}, method="POST")
        try:
            with self._open(req, timeout=HTTP_TIMEOUT) as resp:
                return resp.read()
        except urllib.error.HTTPError as err:
            try:
                codes = _error_codes(err.read())
            except (OSError, http.client.HTTPException):
                codes = []
            err.close()
            if err.code in auth_statuses or any(c in AUTH_CODES for c in codes):
                raise LinearAuthError(f"Linear rejected the app credentials (HTTP {err.code})") from None
            try:
                retry_after = max(0, int(err.headers.get("retry-after", "0"))) if err.headers else 0
            except ValueError:
                retry_after = 0
            if err.code == 429 or RATE_LIMIT_CODE in codes:  # never "no wait": the callers tell a quota from any other refusal by it
                retry_after = retry_after or RATE_LIMIT_WAIT
            refused = 400 <= err.code < 500 and err.code != 408 and bool(codes)  # a 408 is a timeout; a 4xx with no GraphQL body may come from anything
            raise SourceError(f"Linear answered HTTP {err.code} {','.join(codes)}".strip(), retry_after, nothing_created=refused) from None
        except (OSError, ValueError, http.client.HTTPException) as err:  # URLError, timeouts, DNS, a reply cut in the middle
            never_connected = isinstance(getattr(err, "reason", None), (socket.gaierror, ConnectionRefusedError))
            raise SourceError(f"Linear is unreachable ({type(err).__name__})", nothing_created=never_connected) from None

    def token(self) -> str:
        if self._token and self._now() < self._expires:
            return self._token
        form = urllib.parse.urlencode({"grant_type": "client_credentials", "client_id": self._id, "client_secret": self._secret, "scope": self._scope})
        raw = self._send(TOKEN_URL, form.encode(), {"content-type": "application/x-www-form-urlencoded"}, (400, 401, 403))
        try:
            reply = json.loads(raw)
            token = self._token = str(reply["access_token"])
            self._expires = self._now() + timedelta(seconds=int(reply.get("expires_in", 3600))) - TOKEN_MARGIN
        except (ValueError, KeyError, TypeError, AttributeError):
            raise SourceError("Linear sent an unreadable token reply") from None
        return token  # not self._token: another turn may have dropped it meanwhile

    def query(self, query: str, variables: dict) -> dict:
        """The GraphQL ``data``. A 401 renews the token once; a second 401 is an auth error."""
        for attempt in (0, 1):
            try:
                token = self.token()
            except SourceError as err:
                err.nothing_created = True  # the request itself was never sent
                raise
            headers = {"content-type": "application/json", "authorization": f"Bearer {token}"}
            try:
                raw = self._send(GRAPHQL_URL, json.dumps({"query": query, "variables": variables}).encode(), headers, (401,))
            except LinearAuthError:
                self._token = None
                if attempt:
                    raise
                continue
            try:
                reply = json.loads(raw)
                if reply.get("errors") or not isinstance(reply.get("data"), dict):
                    codes = _error_codes(raw)
                    limited = RATE_LIMIT_CODE in codes
                    raise SourceError(f"Linear answered errors {','.join(codes)}".strip(), RATE_LIMIT_WAIT if limited else 0, nothing_created=limited)
                return reply["data"]
            except (ValueError, AttributeError):
                raise SourceError("Linear sent an unreadable reply") from None
        raise AssertionError("unreachable")


def fetch_pages(client: LinearClient, query: str, field: str, flt: dict, first: int) -> list:
    """Every node of a paginated ``field`` (at most MAX_PAGES pages of ``first``)."""
    nodes: list = []
    after, pages = None, set()
    for _ in range(MAX_PAGES):
        page = client.query(query, {"filter": flt, "first": first, "after": after}).get(field)
        if not isinstance(page, dict) or not isinstance(page.get("nodes"), list) or not isinstance(page.get("pageInfo"), dict):
            raise SourceError(f"Linear sent no usable page of {field}")  # retried next cycle from the same cursor, like any odd reply
        nodes += page["nodes"]
        after = page["pageInfo"].get("endCursor")
        if not page["pageInfo"].get("hasNextPage"):
            return nodes
        if not after or after in pages:  # there is more and no way to ask for it: not the same as having read everything
            raise SourceError(f"Linear sent a page of {field} without a usable cursor")
        pages.add(after)
    logger.warning("[linear-chat] Linear: stopped after %d pages of %s", MAX_PAGES, field)
    return nodes


def handle_of(user: Optional[dict]) -> str:
    """The lower-case display name on one line: a name with a line break must not forge lines."""
    user = user or {}
    return " ".join(CONTROL.sub(" ", str(user.get("displayName") or user.get("name") or "")).split()).lower()
