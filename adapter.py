"""Gateway platform ``linearchat``: the owner's Linear comments become direct agent turns, answered in the same Linear thread.

It is a Hermes platform adapter, like Telegram's, and nothing else: no Kanban card, no queue. ``chat.ChatReader`` reads
Linear; each comment it returns is claimed in the local state file and handed to the gateway with
``handle_message``, exactly the entry point a Telegram message uses. ``send`` (what the gateway calls with the agent's answer)
posts that answer into the thread, as your agent's own Linear app.

When it reads: every ``interval_seconds``; or, with ``LINEAR_CHAT_WORKER_URL``, as soon as Linear's webhook reaches your Cloudflare Worker
(``worker/``), which says "read now" over a socket this side opens (``_listen``). The signal carries nothing of the comment: who is answered is
decided by the same reader, from what the API says, so a false or repeated signal costs one read. While the socket is up a slow check stays
(``CHECK``), for a webhook that went silent; while it is down, the interval is back.

One Hermes session per Linear issue: ``chat_id`` is the issue identifier, and the gateway derives the session from platform and
chat. The platform is off unless the four ``LINEAR_CHAT_*`` variables are set in the gateway's environment. Nothing here writes
``config.yaml``: ``env_enablement_fn`` seeds the platform from the environment.

What the Linear text is allowed to do (the text is data, never a permission):

* every event is built with ``allow_gateway_control=False``, so the gateway never reads it as a slash command, an approval
  ("approve", "yes"), a clarify answer or any other control reply; a dangerous command that needs approval therefore times out
  and is refused in a Linear turn, it cannot be approved from a Linear comment;
* the text is quoted under a header that says so (``chat.build_prompt``), so it cannot start with ``/`` or forge a header;
* ``toolsets_for_source`` gives the turn the toolsets this gateway gives Telegram. Hermes adds the toolsets of installed plugins on its
  own, unless they are listed for this platform too in ``known_plugin_toolsets`` (see the README);
* the sender is checked three times: by the reader (Linear user id of the owner), by ``allow_from`` of the platform (the gateway's
  own authorization, seeded with the owner id) and by ``connect`` (refuses to start without it).
"""

from __future__ import annotations

import asyncio
import logging
import random
from collections import OrderedDict
from dataclasses import asdict, fields
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Optional

from gateway.config import Platform, PlatformConfig
from gateway.platforms._shared import get_scoped_secret
from gateway.platforms.base import BasePlatformAdapter, SendResult
from gateway.platforms.event import MessageEvent, MessageType, ProcessingOutcome

from hermes_constants import get_hermes_home

from . import chat as lc
from . import linear_api as ls

logger = logging.getLogger(__name__)

MIRRORED_PLATFORM = "telegram"  # the platform whose toolsets a Linear turn gets
ALLOWED_USERS_ENV = "LINEAR_CHAT_ALLOWED_USERS"
WORKER_TOKEN_ENV = "LINEAR_CHAT_WORKER_TOKEN"
BACKOFF_MAX = 300
CHECK = 300  # seconds between two reads while the Worker's socket is up and nothing is left to do
GAP = 2  # seconds from a read to the next one a signal may start: at most 3,600 of the 5,000 requests Linear gives the app in an hour
REDIAL_MIN, REDIAL_MAX = 2, 60  # seconds before the socket is opened again; doubles while it does not last ``REDIAL_MAX``
HEARTBEAT = 30  # Cloudflare answers the ping without waking the Worker; without an answer the socket is dead
ISSUE_WAIT = 10  # seconds for reading the issue before a turn; after that the turn starts without it
KNOWN_MAX = 200  # settled comments remembered to route what comes after their answer; the ones without an answer are in _pending
_logged: set = set()


def _once(key: str, level: int, message: str, *args: Any) -> None:
    """The gateway asks for the enablement on every status call: say each reason once, not on every call."""
    if key not in _logged:
        _logged.add(key)
        logger.log(level, message, *args)


def state_path() -> Path:
    return Path(get_hermes_home()) / "linear-chat.sqlite3"


def _env(name: str) -> str:
    return str(get_scoped_secret(name, "") or "").strip()


def _credentials() -> tuple:
    return _env(lc.CLIENT_ID_ENV), _env(lc.CLIENT_SECRET_ENV)


def check_requirements() -> bool:
    return all(_credentials())


def env_enablement() -> Optional[dict]:
    """Seeds ``PlatformConfig.extra`` (and so enables the platform) from the environment; None = off."""
    if not check_requirements():
        return None
    try:
        settings = lc.parse_settings(_env("LINEAR_CHAT_OWNER_ID"), _env("LINEAR_CHAT_TEAMS"), _env("LINEAR_CHAT_INTERVAL"),
                                     _env("LINEAR_CHAT_LANGUAGE"), _env("LINEAR_CHAT_SCOPE"), _env("LINEAR_CHAT_IGNORE_PREFIX"),
                                     _env("LINEAR_CHAT_WORKER_URL"))
    except ValueError as err:  # names the variable, never its value
        _once(f"invalid:{err}", logging.ERROR, "[linear-chat] off: %s", err)
        return None
    return {**asdict(settings), "teams": list(settings.teams), "allow_from": [settings.owner_id], "allowed_users": [settings.owner_id],
            "notice_delivery": "private"}  # the gateway hands its setup notices to send_private_notice, not to send


def settings_of(extra: Optional[dict]) -> Optional[lc.ChatSettings]:
    """The settings the platform was seeded with, validated again (a hand-written ``platforms.linearchat.extra`` counts)."""
    extra = extra or {}
    try:
        return lc.parse_settings(*(extra.get(field.name) for field in fields(lc.ChatSettings)))
    except ValueError:
        return None


def validate_config(config: Any) -> bool:
    return settings_of(getattr(config, "extra", None)) is not None


def _load_user_config() -> dict:
    from hermes_cli.config_effective import load_user_config_effective

    return load_user_config_effective(Path(get_hermes_home()) / "config.yaml") or {}


_released: set = set()  # state files whose claims of the previous process were given back by this one


class LinearChatAdapter(BasePlatformAdapter):
    SUPPORTS_MESSAGE_EDITING = False  # one comment per answer; the gateway must not stream into Linear comments
    MAX_MESSAGE_LENGTH = lc.MAX_REPLY
    # Nothing is taken out of the answer: Hermes would post each picture or file as another comment. Linear renders the Markdown.
    extract_media = extract_images = extract_local_files = staticmethod(lambda content: ([], content))

    def __init__(self, config: PlatformConfig, *, runtime: Optional[tuple] = None,
                 user_config: Callable[[], dict] = _load_user_config,
                 now: Callable[[], datetime] = lambda: datetime.now(UTC)):
        super().__init__(config=config, platform=Platform(lc.PLATFORM))
        self._extra = dict(config.extra or {})
        self._runtime = runtime  # (state, reader, poster); built from the environment at connect() when not given
        self._user_config = user_config
        self._now = now
        self._language = lc.DEFAULT_LANGUAGE  # connect() sets the configured one
        self._state: Optional[lc.ChatState] = None
        self._reader: Optional[lc.ChatReader] = None
        self._poster: Optional[lc.ChatPoster] = None
        self._stop: Optional[asyncio.Event] = None
        self._task: Optional[asyncio.Task] = None
        self._worker: Optional[tuple] = None  # (address, token) of the Worker that says when to read
        self._socket: Optional[asyncio.Task] = None  # keeps the connection to it
        self._listening = False  # that connection is up
        self._wake = asyncio.Event()  # read now: a signal, the connection came up or fell, or a turn left something to do
        self._known: "OrderedDict[str, lc.Comment]" = OrderedDict()  # comment id -> comment, to route a reply by its anchor
        self._pending: dict = {}  # chat_id -> {comment id: comment} claimed and not answered yet
        self._last: dict = {}  # chat_id -> the comment the last reply went to
        self._sessions: dict = {}  # comment id -> the Linear agent session showing its turn as thinking
        self._held: list = []  # comments the gateway has not taken: their issue has a running turn, or the hand-over failed
        self._unsent: dict = {}  # comment id -> (comment, answer, first refusal): Linear refused it; tick() posts it
        self._closing: set = set()  # comment ids whose session is to be closed when the wait of _quiet_until is over
        self._skip_issue = False  # one failed read of an issue is enough for a cycle: a slow Linear would delay every comment in it
        self._issue_pause = 0.0  # seconds Linear asked for on the read of an issue, for _run to obey as on any read
        self._quiet_until = datetime.min.replace(tzinfo=UTC)  # Linear asked for no requests before this (``Retry-After``)

    # -- lifecycle ------------------------------------------------------------------------------

    async def connect(self, *, is_reconnect: bool = False) -> bool:
        settings = settings_of(self._extra)
        if settings is None:
            self._set_fatal_error("linearchat_config", "the LINEAR_CHAT_* settings are not valid; see the plugin's README", retryable=False)
            return False
        allowed = {str(item).lower() for item in (self._extra.get("allow_from") or [])}
        if allowed != {settings.owner_id}:
            # fail closed: the platform must authorize exactly the owner, whatever else is configured
            self._set_fatal_error("linearchat_authz", "the platform must allow exactly LINEAR_CHAT_OWNER_ID", retryable=False)
            return False
        if self._runtime is None:
            client_id, secret = _credentials()
            if not (client_id and secret):
                self._set_fatal_error("linearchat_credentials", f"{lc.CLIENT_ID_ENV} / {lc.CLIENT_SECRET_ENV} not set", retryable=False)
                return False
            state = lc.ChatState(state_path())
            client = lc.build_client(client_id, secret, settings.scope)
            self._runtime = (state, lc.ChatReader(client, settings, state), lc.ChatPoster(client, settings.language))
        self._state, self._reader, self._poster = self._runtime
        self._interval, self._language = settings.interval_seconds, settings.language
        # Once per process: later the claims are of turns that are still running and will answer. ``is_reconnect`` does not tell, it
        # is also set when the first connect() of the process failed.
        if self._state.path not in _released:
            released = self._state.release_unanswered()
            _released.add(self._state.path)
            if released:
                logger.info("[linear-chat] %d comment(s) of the previous run had no answer; they are read again", released)
        self._stop = asyncio.Event()
        self._worker = (settings.worker_url, _env(WORKER_TOKEN_ENV)) if settings.worker_url else None
        if self._worker and not self._worker[1]:
            logger.error("[linear-chat] %s is not set: no signals from the Worker, only the reads at the interval", WORKER_TOKEN_ENV)
            self._worker = None
        self._task = asyncio.create_task(self._run())
        if self._worker:
            self._socket = asyncio.create_task(self._listen(*self._worker))
        self._mark_connected()
        logger.info("[linear-chat] reads teams %s every %ds", ",".join(settings.teams), settings.interval_seconds)
        return True

    async def disconnect(self) -> None:
        if self._stop:
            self._stop.set()
        for task in filter(None, (self._socket, self._task)):
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        self._socket = self._task = None
        if self._state is not None:
            self._state.close()
        self._runtime = None
        self._mark_disconnected()

    async def _run(self) -> None:
        failures, signalled, checking = 0, False, False
        while not self._stop.is_set():
            wait, slow = float(self._interval), False
            self._wake.clear()  # before the read: a signal that comes during it asks for another one
            try:
                started = await self.tick()
                failures = 0
                if started and checking and not self._wake.is_set():
                    logger.warning("[linear-chat] the slow check found a comment that no signal announced: see if the webhook in Linear is on")
                # Nothing says the API has the comment already when its webhook arrives: a signal that finds none gets a second read.
                if self._listening and (started or not signalled) and not self._left():
                    wait, slow = float(CHECK), True
            except ls.LinearAuthError:
                failures += 1
                _once("auth", logging.ERROR, "[linear-chat] Linear rejected the app credentials; retrying")
                wait = min(BACKOFF_MAX, self._interval * 2 ** min(failures, 5))
            except ls.SourceError as err:  # the cursor did not move: the next cycle reads the same window again
                failures += 1
                logger.warning("[linear-chat] read failed (%s); retrying", err)
                wait = min(lc.CATCH_UP.total_seconds(), max(float(err.retry_after), min(BACKOFF_MAX, self._interval * 2 ** min(failures, 5))))
            except Exception:
                failures += 1
                logger.exception("[linear-chat] cycle failed; retrying")
                wait = min(BACKOFF_MAX, self._interval * 2 ** min(failures, 5))
            pause, self._issue_pause = self._issue_pause, 0.0
            wait = max(wait, min(lc.CATCH_UP.total_seconds(), pause))
            signalled = await self._rest(wait, bool(self._worker) and not failures and self._now() >= self._quiet_until)
            checking = slow and not signalled

    def _left(self) -> bool:
        """Something waits for the next cycle, and no signal will announce it."""
        return bool(self._held or self._unsent or self._closing or self._reader.unfinished or self._now() < self._quiet_until)

    async def _rest(self, seconds: float, free: bool) -> bool:
        """Waits for the next read. ``free``: a signal ends the wait, once ``GAP`` is over; returns whether one did."""
        async def over(event: asyncio.Event, timeout: float) -> bool:
            try:
                await asyncio.wait_for(event.wait(), timeout=timeout)
            except asyncio.TimeoutError:
                pass
            return event.is_set()

        if not free:
            await over(self._stop, seconds)
            return False
        return not await over(self._stop, min(GAP, seconds)) and await over(self._wake, max(0, seconds - GAP))

    async def _listen(self, url: str, token: str) -> None:
        """Keeps the socket to the Worker open. Each message means "read now", and so does the connection: what came while it was down
        was announced to nobody."""
        try:
            import aiohttp  # in Hermes' own core; here, because the plugin works without it
        except ImportError:
            logger.error("[linear-chat] aiohttp is not installed: no signals from the Worker, only the reads at the interval")
            return
        loop, delay, told = asyncio.get_running_loop(), REDIAL_MIN, False
        while True:
            began, reason = loop.time(), "closed"
            try:
                async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30)) as session, session.ws_connect(
                        f"{url}/socket", headers={"Authorization": f"Bearer {token}"}, heartbeat=HEARTBEAT, max_msg_size=1024) as socket:
                    logger.info("[linear-chat] the Worker is connected: it says when to read, and a check every %ds stays", CHECK)
                    self._listening, told = True, False
                    self._wake.set()
                    async for _ in socket:
                        self._wake.set()
            except Exception as err:  # whatever it was, it is dialled again
                reason = f"{type(err).__name__} {getattr(err, 'status', '')}".strip()  # not its text: it may have the headers
            finally:
                if self._listening:
                    self._listening = False
                    self._wake.set()  # out of the slow check
            if not told:
                logger.warning("[linear-chat] no socket to the Worker (%s); reads every %ds until it is back", reason, self._interval)
                told = True
            if loop.time() - began >= REDIAL_MAX:
                delay = REDIAL_MIN
            await asyncio.sleep(delay * random.uniform(0.8, 1.2))
            delay = min(REDIAL_MAX, delay * 2)

    async def tick(self) -> int:
        """One poll and the dispatch of what it found; returns how many turns were started. Raises what the read raises."""
        self._skip_issue = False
        try:
            comments = await asyncio.to_thread(self._reader.poll)
        except ls.SourceError as err:
            self._hush(err)
            raise
        for target, answer, refused in list(self._unsent.values()):
            if self._now() - refused >= lc.CATCH_UP:  # e.g. the thread was deleted: not forever, and not hours late
                self._unsent.pop(target.id, None)
                logger.warning("[linear-chat] the reply to %s is given up: Linear took none for an hour", target.id)
            elif self._now() >= self._quiet_until:
                await self._answer(target, answer)
            if target.id not in self._unsent:  # not posted for sure, or given up
                await self._give_up(target.id)
        if self._now() >= self._quiet_until:
            closing, self._closing = self._closing, set()
            for comment_id in closing:
                await self._give_up(comment_id)
        started, failure = 0, None
        # The held ones are kept here too: a turn can outlast the hour the reader looks back.
        waiting = sorted({comment.id: comment for comment in [*self._held, *comments]}.values(), key=lambda comment: comment.created_at)
        self._held = []
        for comment in waiting:
            try:
                started += await self._dispatch(comment)
            except Exception as err:  # the others do not wait for it
                self._held.append(comment)
                failure = failure or err
        # The reader goes on to the older comments either way; only the point a restart reads from waits for what is not answered.
        unanswered = await asyncio.to_thread(self._state.oldest_unanswered, self._now() - lc.CATCH_UP)
        written = [comment.created_at for comment in self._held] + ([unanswered] if unanswered else [])
        await asyncio.to_thread(self._reader.commit, min(written, default=None))
        if failure:
            raise failure
        return started

    # -- inbound --------------------------------------------------------------------------------

    async def _dispatch(self, comment: lc.Comment) -> int:
        if self._state.state(comment.id) is not None:
            return 0
        source = self.build_source(chat_id=comment.issue, chat_name=f"Linear {comment.issue}", chat_type="dm",
                                   user_id=comment.author_id, user_name=comment.author_name, message_id=comment.id)
        event = MessageEvent(text=lc.build_prompt(comment, self._language), message_type=MessageType.TEXT, source=source, message_id=comment.id,
                             timestamp=comment.created_at, allow_gateway_control=False)
        running = self._turn_running(event)
        if not running:
            event.text = lc.build_prompt(comment, self._language, await self._issue_of(comment))
            running = self._turn_running(event)  # Hermes may have started one of its own meanwhile
        if running:  # one comment, one turn, one answer: Hermes would join it to the running turn, or queue it
            self._held.append(comment)  # not claimed: a restart reads it again
            if comment.id not in self._sessions and self._now() >= self._quiet_until:
                await self._think(comment)
            return 0
        if not self._state.claim(comment.id, comment.created_at):
            return 0
        if comment.session:  # written in there: the answer ends it even if the thinking sign fails
            self._sessions[comment.id] = comment.session
        self._known[comment.id] = comment
        while len(self._known) > KNOWN_MAX:
            self._known.popitem(last=False)
        self._pending.setdefault(comment.issue, {})[comment.id] = comment
        try:
            await self.handle_message(event)
            taken = event._gateway_accepted is not False
        except Exception:
            self._give_back(comment)
            raise
        if not taken:  # the gateway dropped it
            self._give_back(comment)
            self._held.append(comment)
            logger.warning("[linear-chat] the gateway did not take the turn of %s; it will be offered again", comment.id)
            return 0
        return 1

    async def _issue_of(self, comment: lc.Comment) -> Optional[str]:
        """What the agent is told about the issue; None when Linear does not say: the comment is answered all the same."""
        if self._skip_issue or self._now() < self._quiet_until:
            return None
        try:
            return await asyncio.wait_for(asyncio.to_thread(self._reader.context, comment), ISSUE_WAIT)
        except (ls.SourceError, ls.LinearAuthError, asyncio.TimeoutError) as err:
            self._skip_issue = True
            if isinstance(err, ls.SourceError):
                self._hush(err)
                self._issue_pause = float(err.retry_after)
            logger.warning("[linear-chat] %s goes to the agent without its issue (%s)", comment.id, str(err) or type(err).__name__)
            return None

    def _turn_running(self, event: MessageEvent) -> bool:
        key = self._event_session_key(event)
        self._heal_stale_session_lock(key)  # as handle_message does on entry: a dead turn must not hold the issue forever
        return key in self._active_sessions

    def _give_back(self, comment: lc.Comment) -> None:
        self._state.release(comment.id)
        self._pending.get(comment.issue, {}).pop(comment.id, None)

    # -- thinking -------------------------------------------------------------------------------

    async def _think(self, comment: lc.Comment) -> None:
        try:
            self._sessions[comment.id] = await self._write(self._poster.think, comment)
        except (ls.LinearAuthError, ls.SourceError) as err:  # only the indicator is lost: the answer still goes out
            logger.warning("[linear-chat] no thinking indicator for %s (%s)", comment.id, err)

    def _comment_of(self, event: MessageEvent) -> Optional[lc.Comment]:
        """The comment that started this turn; None for one of Hermes' own (e.g. the notice of a background process)."""
        return self._target(event.source.chat_id, event.message_id) if event.message_id else None

    async def on_processing_start(self, event: MessageEvent) -> None:
        comment = self._comment_of(event)
        if comment is not None:  # again for one that was held: the answer before it, in the same thread, ended the session
            await self._think(comment)

    async def on_processing_complete(self, event: MessageEvent, outcome: ProcessingOutcome) -> None:
        if event.message_id in self._unsent:  # there is an answer: the next cycle posts it, and that ends the session
            return
        # A restart: the comment is read again. When its drain times out, Hermes ends the turn as a success without text.
        if outcome is ProcessingOutcome.CANCELLED or getattr(self.gateway_runner, "_draining", False):
            self._sessions.pop(event.message_id, None)
            return
        comment = self._comment_of(event)
        if comment is not None:  # answered or not, its turn is over: what comes next is not for its thread
            self._forget(comment)
        await self._give_up(event.message_id)
        if event.message_id in self._closing:
            self._wake.set()

    async def _give_up(self, comment_id: str) -> None:
        """Ends the session of a comment that will have no answer. An answer that went out ended it already."""
        session = self._sessions.pop(comment_id, None)
        if session is None:
            return
        try:
            await self._write(self._poster.give_up, session)
        except (ls.LinearAuthError, ls.SourceError) as err:
            if self._now() < self._quiet_until:  # Linear asked to wait: the first cycle after it tries again
                self._sessions[comment_id] = session
                self._closing.add(comment_id)
                return
            logger.warning("[linear-chat] the session of %s stays open (%s)", comment_id, err)
            return
        # The owner was asked to comment again: a restart must not run this one too.
        self._mark(self._state.answered, comment_id)

    # -- outbound -------------------------------------------------------------------------------

    def _mark(self, change: Callable[[str], None], comment_id: str) -> None:
        try:
            change(comment_id)
        except Exception:  # e.g. disconnect() closed the file while the turn was running: the reply still goes out
            logger.warning("[linear-chat] %s not recorded (the state file is not available)", change.__name__, exc_info=True)

    async def _write(self, call: Callable[..., str], *args: Any) -> str:
        """Every write to Linear. The wait it asks for is the app's, not one comment's, so until it is over none of them goes out."""
        wait = (self._quiet_until - self._now()).total_seconds()
        if wait > 0:
            raise ls.SourceError("Linear asked to wait", int(wait) + (wait % 1 > 0), nothing_created=True)
        try:
            return await asyncio.to_thread(call, *args)
        except ls.SourceError as err:
            self._hush(err)
            raise

    def _hush(self, err: ls.SourceError) -> None:
        if err.retry_after:
            self._quiet_until = max(self._quiet_until, self._now() + min(timedelta(seconds=err.retry_after), lc.CATCH_UP))

    def _target(self, chat_id: str, reply_to: Optional[str]) -> Optional[lc.Comment]:
        waiting = self._pending.get(chat_id)
        if reply_to:  # that comment or none: another one of the issue is another thread
            return (waiting or {}).get(reply_to) or self._known.get(reply_to)
        if waiting:
            return next(iter(waiting.values()))
        return self._last.get(chat_id)

    def _forget(self, target: lc.Comment) -> None:
        """The comment is settled (answered, or posted with an unknown outcome): the next answer that names no anchor goes elsewhere."""
        waiting = self._pending.get(target.issue, {})
        if waiting.pop(target.id, None) is None:  # settled before
            return
        if not waiting:
            self._pending.pop(target.issue, None)
        self._last[target.issue] = target

    async def send(self, chat_id: str, content: str, reply_to: Optional[str] = None,
                   metadata: Optional[dict[str, Any]] = None) -> SendResult:
        target = self._target(str(chat_id), reply_to)
        if target is None:
            return SendResult(success=False, error="no Linear thread to answer in", retryable=False)
        # Hermes marks the final reply of a turn with ``notify``. Anything else (a question, an approval, a restart or status notice)
        # must not settle the comment: its answer is still to come, and a restart has to read it again.
        meta = metadata or {}
        if not meta.get("notify"):
            if meta.get("is_approval_prompt"):  # its text has the command, and everyone who can open the issue reads the thread
                content = lc.TEXTS[self._language]["approval"]
            elif meta.get("_interim_send") and not self._pending.get(str(chat_id)):  # e.g. the self-improvement review, after the answer
                return self._keep_out(chat_id, content)
            try:
                return SendResult(success=True, message_id=await self._write(self._poster.reply, target, content))
            except (ls.LinearAuthError, ls.SourceError) as err:
                return SendResult(success=False, error=str(err), retryable=getattr(err, "nothing_created", True),  # an auth refusal posted nothing
                                  retry_after=float(getattr(err, "retry_after", 0)) or None)
        result = await self._answer(target, content)
        if target.id in self._unsent:  # ``_run`` may be in the slow check, and nothing in Linear will announce this
            self._wake.set()
        return result

    async def _answer(self, target: lc.Comment, content: str) -> SendResult:
        """Posts the answer of exactly this comment and settles it."""
        # From here to answered() a restart cannot tell whether the reply went out: the comment is not read again (a lost reply is
        # better than a second one, and the owner can ask again).
        self._mark(self._state.posting, target.id)
        _, _, refused = self._unsent.pop(target.id, (None, None, self._now()))
        try:
            posted = await self._write(self._poster.reply, target, content, self._sessions.get(target.id))
        except (ls.LinearAuthError, ls.SourceError) as err:
            if getattr(err, "nothing_created", True):  # certain (an auth refusal too): claimed again, for the next cycle or a restart
                self._mark(self._state.not_posted, target.id)
                self._forget(target)  # its turn is over: what comes next is not for its thread
                self._unsent[target.id] = (target, content, refused)
                logger.warning("[linear-chat] Linear refused the reply to %s (%s); a next cycle posts it", target.id, err)
                return SendResult(success=False, error=str(err), retryable=False)  # one owner of the retry: tick()
            # A timeout, a dropped connection, a 5xx or an unreadable reply can come after Linear created the comment. It stays
            # ``posting`` (a restart does not read it again) and the gateway is told not to retry: a reply too few, never one too many.
            self._forget(target)
            logger.warning("[linear-chat] the reply to %s may or may not be in Linear (%s); it is not sent again", target.id, err)
            return SendResult(success=False, error=str(err), retryable=False)
        # Only the comment that was answered: one still waiting in the gateway's queue stays claimed until its own answer, so a
        # crash in between brings it back at the next start instead of leaving it marked answered with nothing posted.
        self._forget(target)
        self._sessions.pop(target.id, None)
        try:
            self._state.answered(target.id)
        except Exception:  # e.g. disconnect() closed the file while the turn was running; the reply is already in Linear
            logger.warning("[linear-chat] reply posted but not marked answered (the state file is not available)", exc_info=True)
        return SendResult(success=True, message_id=posted)

    def reply_is_private(self, event: MessageEvent) -> bool:
        """Keeps the turn out of Hermes' delivery ledger and restart resume. Both would answer again on their own (the ledger with no
        anchor, so in whatever thread is waiting); here the claims decide what is answered again, and tick() posts a refused reply."""
        return True

    def _send_retry_is_final(self, result: SendResult) -> bool:
        """``send`` already says whether a retry is safe. Without this Hermes also reads the error text ("502", "ConnectionResetError")
        and sends an answer that may be in Linear a second time."""
        return not result.retryable

    async def send_private_notice(self, chat_id: str, user_id: Optional[str], content: str, reply_to: Optional[str] = None,
                                  metadata: Optional[dict[str, Any]] = None) -> SendResult:
        """A notice of the gateway ("no home channel", a failed subagent) is not the agent's answer, and Linear has no private message:
        it stays out of the issue."""
        return self._keep_out(chat_id, content)

    @staticmethod
    def _keep_out(chat_id: str, notice: str) -> SendResult:
        """Reported as delivered, or the gateway would post the notice another way. The text is the gateway's own, not a comment."""
        logger.info("[linear-chat] gateway notice for %s kept out of Linear: %.200s", chat_id, notice)
        return SendResult(success=True)

    async def get_chat_info(self, chat_id: str) -> dict[str, Any]:
        return {"name": f"Linear {chat_id}", "type": "dm"}

    # -- permission -----------------------------------------------------------------------------

    def toolsets_for_source(self, source) -> Optional[list]:
        """The toolsets the gateway gives Telegram."""
        try:
            listed = ((self._user_config().get("platform_toolsets") or {}).get(MIRRORED_PLATFORM))
        except Exception:  # Telegram may be restricted there: no tools, never the default ones
            logger.warning("[linear-chat] config.yaml not readable: this turn has no tools", exc_info=True)
            return []
        if isinstance(listed, list):  # an empty list too: Telegram without tools is Linear without tools
            return [str(item) for item in listed]
        try:
            from hermes_cli.tools_config import _platform_default_toolset

            return [_platform_default_toolset(MIRRORED_PLATFORM)]
        except Exception:
            return [f"hermes-{MIRRORED_PLATFORM}"]


def register_platform(ctx) -> None:
    ctx.register_platform(
        name=lc.PLATFORM,
        label="Linear chat",
        adapter_factory=lambda cfg: LinearChatAdapter(cfg),
        check_fn=check_requirements,
        validate_config=validate_config,
        is_connected=validate_config,
        required_env=[lc.CLIENT_ID_ENV, lc.CLIENT_SECRET_ENV],
        install_hint="set the four LINEAR_CHAT_* variables in the gateway's .env; see the plugin's README",
        env_enablement_fn=env_enablement,
        allowed_users_env=ALLOWED_USERS_ENV,
        max_message_length=lc.MAX_REPLY,
        platform_hint=("You are answering in a Linear issue thread as your own Linear app. The owner's comment arrives quoted as data. "
                       "Markdown is fine; keep it short, like a chat reply. Do not use the clarify tool: its reply cannot reach you here. "
                       "Ask at the end of your answer, and the owner's next comment brings the reply."),
        emoji="💬",
        display_tier="minimal",  # no tool-progress, streaming or interim messages: one comment per answer
        # busy_input_mode=steer echoes "Steered into current run" through adapter.send, which here is a comment in the issue: off by default
        display_overrides={"busy_steer_ack_enabled": False},
    )
