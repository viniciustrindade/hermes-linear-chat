"""The ``linearchat`` platform against Hermes' real gateway classes: how a Linear comment becomes a direct turn, how the answer
goes back, and what the text is (not) allowed to do.

Needs a Hermes checkout (``HERMES_AGENT_DIR``), and fails on purpose without one.
"""

import asyncio
import logging
import os
import sqlite3
import sys
import tempfile
import time
import types
import unittest
import urllib.error
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest import mock

from aiohttp import web

HOME = tempfile.mkdtemp(prefix="linear-chat-home-")
os.environ["HERMES_HOME"] = HOME
sys.path.insert(0, os.path.expanduser(os.environ.get("HERMES_AGENT_DIR", "~/.hermes/hermes-agent")))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from gateway.authz_mixin import GatewayAuthorizationMixin  # noqa: E402
from gateway.config import GatewayConfig, Platform, PlatformConfig  # noqa: E402
from gateway.platform_registry import PlatformEntry, platform_registry  # noqa: E402
from gateway.platforms.event import MessageEvent, ProcessingOutcome  # noqa: E402

import test_chat as core  # noqa: E402  (its fake Linear API)
from _plugin_pkg import load  # noqa: E402

chat = load("chat")
ls = load("linear_api")
adapter_mod = load("adapter")

OWNER = "3f0c2b7a-5d1e-4c86-9a42-7be0d1f6c358"
STRANGER = "0b7c1d2e-1111-4222-8333-444455556666"
T0 = datetime(2026, 12, 26, 12, 0, 0, tzinfo=UTC)
EXTRA = {"owner_id": OWNER, "teams": ["ENG"], "interval_seconds": 10, "allow_from": [OWNER], "allowed_users": [OWNER]}
FINAL = {"notify": True}  # how Hermes marks the final reply of a turn (gateway/platforms/base.py, _mark_notify_metadata)
INTERIM = {"_interim_send": True}  # and what is sent in the middle of one
ENV = {chat.CLIENT_ID_ENV: "app-id", chat.CLIENT_SECRET_ENV: "app-secret", "LINEAR_CHAT_OWNER_ID": OWNER, "LINEAR_CHAT_TEAMS": "ENG"}


def comment(id_="c1", body="hi there", issue="ENG-123", parent=None, author=OWNER):
    return chat.Comment(id=id_, issue=issue, issue_id=f"uuid-{issue}", parent_id=parent or id_, body=body,
                        created_at=T0 + timedelta(seconds=5), url=f"https://linear.app/x/issue/{issue}#comment-{id_}",
                        author_id=author, author_name="owner")


class FakeReader:
    def __init__(self):
        self.batches = []  # each poll pops one batch; an Exception in it is raised
        self.polls = 0
        self.kept = []  # per commit: the oldest comment a restart has to read again
        self.issue = "State: Todo"  # an Exception is raised, a callable is run
        self.asked = []  # the comments whose issue was read
        self.unfinished = False

    def commit(self, keep_from=None):
        self.kept.append(keep_from)

    def context(self, target):
        self.asked.append(target.id)
        if isinstance(self.issue, Exception):
            raise self.issue
        return self.issue() if callable(self.issue) else self.issue

    def poll(self):
        self.polls += 1
        batch = self.batches.pop(0) if self.batches else []
        if isinstance(batch, Exception):
            raise batch
        return batch


class FakePoster:
    def __init__(self):
        self.calls = []
        self.fail = []
        self.sessions = []  # the session each reply went through (None: a plain comment)
        self.thoughts = []
        self.think_fails = None
        self.gave_up = []
        self.give_up_fails = None

    def think(self, target):
        if self.think_fails:
            raise self.think_fails
        self.thoughts.append(target.id)
        return f"s-{target.parent_id}"

    def give_up(self, session):
        if self.give_up_fails:
            raise self.give_up_fails
        self.gave_up.append(session)

    def reply(self, target, body, session=None):
        if self.fail:
            raise self.fail.pop(0)
        self.sessions.append(session)
        self.calls.append((target.id, target.parent_id, body))
        return f"https://linear.app/x#reply-{len(self.calls)}"


def gateway_run_stub(testcase, home):
    """``gateway.run`` pulls the whole gateway (dotenv, SDKs); the notice code only asks it for these four names."""
    stub = types.ModuleType("gateway.run")
    stub._AGENT_PENDING_SENTINEL = object()
    stub._hermes_home = Path(home)
    stub._load_gateway_config = dict
    stub._platform_config_key = lambda platform: platform.value
    patcher = mock.patch.dict(sys.modules, {"gateway.run": stub})
    patcher.start()
    testcase.addCleanup(patcher.stop)


class Base(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.state = chat.ChatState(Path(self.tmp.name) / "linear-chat.sqlite3")
        self.addCleanup(self.state.close)
        self.reader, self.poster = FakeReader(), FakePoster()
        self.events = []
        self.accept = True

    def make(self, extra=None, **kw):
        config = PlatformConfig(enabled=True, extra=dict(EXTRA if extra is None else extra))
        adapter = adapter_mod.LinearChatAdapter(config, runtime=(self.state, self.reader, self.poster),
                                                now=lambda: T0, **kw)

        async def handle_message(event):
            self.events.append(event)
            event._gateway_accepted = self.accept

        adapter.handle_message = handle_message
        adapter._state, adapter._reader, adapter._poster = self.state, self.reader, self.poster
        return adapter


    def _real_reader(self):
        api, clock = core.FakeLinear(), core.Clock(T0)
        api.page_size = chat.PAGE
        settings = chat.ChatSettings(owner_id=OWNER, teams=("ENG",), interval_seconds=10)
        self.reader = chat.ChatReader(ls.LinearClient("id", "secret", api, clock, scope=chat.SCOPE), settings, self.state, clock)

        async def tick(adapter, seconds):
            clock.now = T0 + timedelta(seconds=seconds)
            return await adapter.tick()

        return api, tick

    def _real_gateway(self, adapter):
        """Hermes' own ``handle_message`` instead of the stand-in. Its busy handler answers "handled" to a comment it steered into the
        running turn without marking the event as accepted (gateway/run_busy.py)."""
        del adapter.handle_message
        turns, steered, finish, began = [], [], asyncio.Event(), asyncio.Event()

        async def turn(event):
            turns.append(event.message_id)
            began.set()
            await finish.wait()
            return f"resposta de {event.message_id}"

        async def busy(event, session_key):
            steered.append(event.message_id)
            return True

        adapter.set_message_handler(turn)
        adapter.set_busy_session_handler(busy)

        async def settle():
            finish.set()
            await asyncio.gather(*adapter._background_tasks)

        return turns, steered, settle, began


class Registration(unittest.TestCase):
    def test_the_platform_registers_with_arguments_the_real_registry_accepts(self):
        seen = {}

        class Ctx:
            def register_platform(self, **kw):
                seen["entry"] = PlatformEntry(**kw)  # a wrong keyword is a TypeError here, as in Hermes

        adapter_mod.register_platform(Ctx())
        entry = seen["entry"]
        self.assertEqual(entry.name, "linearchat")
        self.assertEqual(entry.display_tier, "minimal", "no tool progress, streaming or interim messages in a Linear thread")
        self.assertEqual(entry.display_overrides, {"busy_steer_ack_enabled": False}, "a comment Hermes steers posts no notice")
        self.assertIs(entry.trusted_inbound, False, "a chat platform must keep the gateway's own authorization")
        self.assertEqual(entry.allowed_users_env, "LINEAR_CHAT_ALLOWED_USERS")
        self.assertEqual(sorted(entry.required_env), [chat.CLIENT_ID_ENV, chat.CLIENT_SECRET_ENV])
        self.assertTrue(callable(entry.env_enablement_fn))


class Enablement(unittest.TestCase):
    def setUp(self):
        adapter_mod._logged.clear()

    def enable(self, **over):
        with mock.patch.dict(os.environ, {**ENV, **over}):
            return adapter_mod.env_enablement()

    def test_four_variables_enable_it_and_the_owner_is_the_only_allowed_user(self):
        self.assertEqual(self.enable(), {**EXTRA, "language": "en", "scope": chat.SCOPE, "ignore_prefix": "", "worker_url": "", "notice_delivery": "private"})

    def test_what_is_seeded_is_what_the_adapter_reads_back(self):
        extra = self.enable(LINEAR_CHAT_INTERVAL="30", LINEAR_CHAT_LANGUAGE="pt", LINEAR_CHAT_SCOPE="read,write", LINEAR_CHAT_IGNORE_PREFIX="[bot]")
        self.assertEqual(adapter_mod.settings_of(extra), chat.ChatSettings(OWNER, ("ENG",), 30, "pt", "read,write", "[bot]"))

    def test_without_one_of_the_four_it_is_off(self):
        for name in ENV:
            self.assertIsNone(self.enable(**{name: ""}), name)

    def test_the_generic_linear_credentials_are_not_used(self):
        self.assertIsNone(self.enable(**{chat.CLIENT_ID_ENV: "", chat.CLIENT_SECRET_ENV: "", "LINEAR_CLIENT_ID": "x", "LINEAR_CLIENT_SECRET": "y"}))

    def test_an_invalid_value_keeps_it_off_and_is_named_once_without_its_value(self):
        with self.assertLogs(adapter_mod.logger, logging.ERROR) as logs:
            for _ in range(3):  # the gateway asks on every status call
                self.assertIsNone(self.enable(LINEAR_CHAT_OWNER_ID="lin_api_pasted"))
        self.assertEqual(len(logs.records), 1)
        self.assertIn("LINEAR_CHAT_OWNER_ID", logs.output[0])
        self.assertNotIn("lin_api_pasted", logs.output[0])

    def test_the_gateway_check_and_validation_follow_the_credentials_and_the_seeded_settings(self):
        with mock.patch.dict(os.environ, ENV):
            self.assertTrue(adapter_mod.check_requirements())
        with mock.patch.dict(os.environ, {chat.CLIENT_ID_ENV: "", chat.CLIENT_SECRET_ENV: ""}):
            self.assertFalse(adapter_mod.check_requirements())
        self.assertTrue(adapter_mod.validate_config(PlatformConfig(enabled=True, extra=EXTRA)))
        self.assertFalse(adapter_mod.validate_config(PlatformConfig(enabled=True, extra={**EXTRA, "owner_id": "some-name"})))


class Authorization(unittest.TestCase):
    """The gateway's own allowlist, not trusted_inbound: only the owner's id is let in."""

    def test_the_gateway_authorizes_the_owner_and_nobody_else(self):
        class Runner(GatewayAuthorizationMixin):
            pass

        class Ctx:
            def register_platform(self, **kw):
                platform_registry.register(PlatformEntry(**kw))

        adapter_mod.register_platform(Ctx())
        # the registry is process-wide: leave it as found (a registered platform also changes which variables Hermes scrubs)
        self.addCleanup(platform_registry.unregister, "linearchat")
        config = PlatformConfig(enabled=True, extra=dict(EXTRA))
        adapter = adapter_mod.LinearChatAdapter(config)
        runner = object.__new__(Runner)
        runner.config = GatewayConfig(platforms={Platform("linearchat"): config})
        runner.adapters = {Platform("linearchat"): adapter}
        runner._pairing_store_for = lambda source: None
        for key in ("LINEAR_CHAT_ALLOWED_USERS", "GATEWAY_ALLOWED_USERS", "GATEWAY_ALLOW_ALL_USERS", "LINEARCHAT_ALLOW_ALL_USERS"):
            os.environ.pop(key, None)

        def source(user):
            return adapter.build_source(chat_id="ENG-123", chat_type="dm", user_id=user, user_name="x", message_id="m")

        self.assertTrue(runner._is_user_authorized(source(OWNER)))
        self.assertFalse(runner._is_user_authorized(source(STRANGER)))


class Inbound(Base):
    async def test_a_comment_becomes_a_direct_turn_in_the_session_of_its_issue(self):
        adapter = self.make()
        self.reader.batches = [[comment("c1", "hi there")]]
        self.assertEqual(await adapter.tick(), 1)
        (event,) = self.events
        self.assertEqual((event.source.platform, event.source.chat_id, event.source.chat_type), (Platform("linearchat"), "ENG-123", "dm"))
        self.assertEqual((event.source.user_id, event.message_id), (OWNER, "c1"))
        self.assertEqual(event.text, chat.build_prompt(comment("c1", "hi there"), "en", "State: Todo"))
        self.assertEqual(self.state.state("c1"), "claimed")

    async def test_without_the_issue_the_comment_is_answered_all_the_same(self):
        for failure in (ls.SourceError("Linear is unreachable (URLError)"), ls.LinearAuthError("no"), lambda: time.sleep(0.3) or "too late"):
            with self.subTest(failure=failure), mock.patch.object(adapter_mod, "ISSUE_WAIT", 0.05):
                self.setUp()
                adapter = self.make()
                self.reader.issue, self.reader.batches = failure, [[comment("c1")]]
                self.assertEqual(await adapter.tick(), 1)
                self.assertEqual(self.events[0].text, chat.build_prompt(comment("c1")))

    async def test_the_issue_is_not_read_during_a_pause_linear_asked_for_elsewhere(self):
        adapter = self.make()
        adapter._quiet_until = T0 + timedelta(seconds=30)  # e.g. on the post of an answer
        self.reader.batches = [[comment("c1")]]
        self.assertEqual(await adapter.tick(), 1)
        self.assertEqual((self.reader.asked, self.events[0].text), ([], chat.build_prompt(comment("c1"))))

    async def test_the_log_says_why_the_issue_was_not_read(self):
        adapter = self.make()
        self.reader.issue, self.reader.batches = (lambda: time.sleep(0.3)), [[comment("c1")]]
        with mock.patch.object(adapter_mod, "ISSUE_WAIT", 0.05), self.assertLogs(adapter_mod.logger, "WARNING") as logs:
            await adapter.tick()
        self.assertIn("TimeoutError", logs.output[0])

    async def test_a_slow_linear_delays_a_cycle_once_and_not_once_per_comment(self):
        adapter = self.make()
        self.reader.issue = asyncio.TimeoutError()
        self.reader.batches = [[comment("c1"), comment("c2", issue="ENG-1"), comment("c3", issue="ENG-2")], [comment("c4", issue="ENG-3")]]
        self.assertEqual(await adapter.tick(), 3)
        self.assertEqual(self.reader.asked, ["c1"])
        self.reader.issue = "State: Todo"
        self.assertEqual(await adapter.tick(), 1)
        self.assertEqual(self.reader.asked, ["c1", "c4"], "the next cycle tries again")

    async def test_a_pause_linear_asked_for_on_the_issue_is_kept_and_nothing_more_is_read(self):
        adapter = self.make()
        self.reader.issue = ls.SourceError("Linear answered HTTP 429", 90, nothing_created=True)
        self.reader.batches = [[comment("c1"), comment("c2", issue="ENG-1")]]
        self.assertEqual(await adapter.tick(), 2)
        self.assertEqual(self.reader.asked, ["c1"])
        self.assertEqual(adapter._quiet_until, T0 + timedelta(seconds=90))

    async def test_the_issue_is_read_when_the_turn_starts_and_not_while_the_comment_waits(self):
        adapter = self.make()
        turns, _, settle, _ = self._real_gateway(adapter)
        self.reader.batches = [[comment("c1")], [comment("c2")]]
        for _ in range(3):
            await adapter.tick()
        self.assertEqual(self.reader.asked, ["c1"])
        await settle()
        await adapter.tick()
        await settle()
        self.assertEqual((self.reader.asked, turns), (["c1", "c2"], ["c1", "c2"]))

    async def test_a_turn_that_starts_while_the_issue_is_read_holds_the_comment(self):
        """Hermes starts turns of its own (the notice of a background process): the comment must not be joined to one."""
        adapter = self.make()
        running = iter([False, True])
        adapter._turn_running = lambda event: next(running)
        self.reader.batches = [[comment("c1")]]
        self.assertEqual(await adapter.tick(), 0)
        self.assertEqual((self.events, [held.id for held in adapter._held]), ([], ["c1"]))
        self.assertIsNone(self.state.state("c1"))

    async def test_the_text_never_controls_the_gateway(self):
        adapter = self.make()
        self.reader.batches = [[comment("c1", "/approve"), comment("c2", "approve"), comment("c3", "/yolo"), comment("c4", "yes")]]
        await adapter.tick()
        self.assertEqual(len(self.events), 4)
        for event in self.events:
            self.assertIs(event.allow_gateway_control, False)
            self.assertFalse(event.is_command(), event.text)
            self.assertIsNone(event.get_command())

    async def test_a_second_comment_waits_for_the_running_turn_and_gets_one_turn_and_one_answer(self):
        adapter = self.make()
        turns, steered, settle, began = self._real_gateway(adapter)
        self.reader.batches = [[comment("c1")], [comment("c1"), comment("c2")], [], [comment("c1"), comment("c2")]]
        self.assertEqual([await adapter.tick() for _ in range(3)], [1, 0, 0])
        await asyncio.wait_for(began.wait(), 5)
        self.assertEqual((turns, steered), (["c1"], []), "c2 is not handed over while c1's turn runs")
        self.assertIsNone(self.state.state("c2"), "a restart reads it again")
        self.assertEqual(sorted(self.poster.thoughts), ["c1", "c2"], "it shows as thinking while it waits, and asks for that once")
        await settle()
        self.assertEqual(await adapter.tick(), 1)
        await settle()
        self.assertEqual(turns, ["c1", "c2"])
        self.assertEqual(self.poster.calls, [("c1", "c1", "resposta de c1"), ("c2", "c2", "resposta de c2")])
        self.assertEqual((self.poster.sessions, self.poster.gave_up), (["s-c1", "s-c2"], []))

    async def test_the_review_hermes_sends_after_an_answer_does_not_reach_the_comment_that_waits(self):
        """The review of c1's turn has no anchor and leaves once its answer was delivered, with c2 already written."""
        adapter = self.make()
        _, _, settle, began = self._real_gateway(adapter)
        adapter.set_busy_session_handler(None)  # Hermes queues c2 instead of steering it
        self.reader.batches = [[comment("c1")], [comment("c2")]]
        await adapter.tick()
        await asyncio.wait_for(began.wait(), 5)
        (session,) = adapter._active_sessions
        adapter.register_post_delivery_callback(session, lambda: adapter.send("ENG-123", "Skill modificada", metadata=INTERIM))
        await adapter.tick()
        await settle()
        self.assertEqual(self.poster.calls[0], ("c1", "c1", "resposta de c1"))
        self.assertNotIn("Skill modificada", [body for _, _, body in self.poster.calls])

    async def test_a_comment_that_waited_longer_than_the_reader_looks_back_is_still_answered(self):
        adapter = self.make()
        turns, _, settle, _ = self._real_gateway(adapter)
        self.reader.batches = [[comment("c1")], [comment("c2")]]
        await adapter.tick()
        await adapter.tick()
        await settle()
        await adapter.tick()  # the reader no longer offers c2
        await settle()
        self.assertEqual(turns, ["c1", "c2"])

    async def test_a_hand_over_that_raises_keeps_the_held_comments(self):
        adapter = self.make()
        adapter._held = [comment("c1"), comment("c2")]
        works = adapter.handle_message
        adapter.handle_message = mock.AsyncMock(side_effect=RuntimeError("gateway"))
        with self.assertRaises(RuntimeError):
            await adapter.tick()
        adapter.handle_message = works
        self.assertEqual(await adapter.tick(), 2)  # the reader offers neither: they are older than it looks back
        self.assertEqual([event.message_id for event in self.events], ["c1", "c2"])

    async def test_a_running_turn_holds_only_the_comments_of_its_own_issue(self):
        adapter = self.make()
        turns, _, settle, _ = self._real_gateway(adapter)
        self.reader.batches = [[comment("c1"), comment("c2"), comment("c3", issue="ENG-1")]]
        self.assertEqual(await adapter.tick(), 2)
        await settle()
        self.assertEqual(sorted(turns), ["c1", "c3"])  # the two turns run side by side

    async def test_one_session_per_issue(self):
        adapter = self.make()
        self.reader.batches = [[comment("c1", issue="ENG-123"), comment("c2", issue="ENG-123"), comment("c3", issue="ENG-1"),
                                comment("c4", issue="ENG-123", parent="c1")]]
        await adapter.tick()
        keys = [adapter._event_session_key(event) for event in self.events]
        self.assertEqual(keys[0], keys[1])
        self.assertEqual(keys[0], keys[3], "a reply inside a thread stays in the issue's session")
        self.assertNotEqual(keys[0], keys[2])

    async def test_a_comment_is_handed_over_once_even_if_the_reader_offers_it_again(self):
        adapter = self.make()
        self.reader.batches = [[comment("c1")], [comment("c1")]]
        self.assertEqual(await adapter.tick(), 1)
        self.assertEqual(await adapter.tick(), 0)
        self.assertEqual(len(self.events), 1)

    async def test_a_turn_the_gateway_drops_gives_the_claim_back(self):
        adapter = self.make()
        self.accept = False
        self.reader.batches = [[comment("c1")], [comment("c1")]]
        self.assertEqual(await adapter.tick(), 0)
        self.assertIsNone(self.state.state("c1"))
        self.assertEqual(self.reader.kept, [comment("c1").created_at], "or a restart does not read it again after the overlap")
        self.accept = True
        self.assertEqual(await adapter.tick(), 1)

    async def test_a_failed_read_propagates_and_starts_nothing(self):
        adapter = self.make()
        self.reader.batches = [ls.SourceError("Linear is unreachable (URLError)")]
        with self.assertRaises(ls.SourceError):
            await adapter.tick()
        self.assertEqual(self.events, [])
        self.assertEqual(self.reader.kept, [])

    async def test_a_hand_over_that_raises_does_not_stop_the_others(self):
        adapter = self.make()

        async def refuses(event):
            if event.message_id == "c3":
                raise RuntimeError("gateway busy")
            self.events.append(event)
            event._gateway_accepted = True

        works, adapter.handle_message = adapter.handle_message, refuses
        self.reader.batches = [[comment("c2"), comment("c3"), comment("c4", issue="ENG-1")]]
        with self.assertRaises(RuntimeError):
            await adapter.tick()
        self.assertEqual([self.state.state(id_) for id_ in ("c2", "c3", "c4")], ["claimed", None, "claimed"])
        self.assertEqual(self.reader.kept, [comment("c3").created_at])
        adapter.handle_message = works  # the gateway recovers
        self.assertEqual(await adapter.tick(), 1)

    async def test_the_cursor_is_free_once_every_comment_was_answered(self):
        adapter = self.make()
        self.reader.batches = [[comment("c1")]]
        await adapter.tick()
        await adapter.send("ENG-123", "resposta", reply_to="c1", metadata=FINAL)
        await adapter.tick()
        self.assertEqual(self.reader.kept, [comment("c1").created_at, None])

    async def test_a_busy_issue_does_not_keep_the_reader_from_the_older_comments_of_another(self):
        """101 comments, the oldest of another issue and about to leave the one-hour window."""
        api, tick = self._real_reader()
        adapter = self.make()
        turns, _, settle, _ = self._real_gateway(adapter)
        await tick(adapter, 0)
        busy = [core.node(f"c{n}", at=T0 + timedelta(seconds=n)) for n in range(2, chat.PAGE * ls.MAX_PAGES + 2)]
        api.comments = [core.node("old", at=T0 + timedelta(seconds=1), issue="ENG-1"), *busy]
        for seconds in (3580, 3590, 3620):
            await tick(adapter, seconds)
        await settle()
        self.assertEqual(sorted(turns), ["c2", "old"])

    async def test_a_restart_reads_again_what_waits_and_what_has_no_answer_yet(self):
        first, second = core.node("c1", at=T0 + timedelta(seconds=5)), core.node("c2", at=T0 + timedelta(seconds=300))
        for written in ([first], [first, second]):  # c1's turn takes 20 minutes, c2 waits for 15 of them
            with self.subTest(written=len(written)):
                self.setUp()
                api, tick = self._real_reader()
                adapter = self.make()
                self._real_gateway(adapter)
                await tick(adapter, 0)
                api.comments = written
                for seconds in (10, 310, 1200):
                    await tick(adapter, seconds)
                for task in list(adapter._background_tasks):  # the process dies
                    task.cancel()
                self.state.release_unanswered()
                await tick(self.make(), 1210)
                self.assertEqual([event.message_id for event in self.events], [node["id"] for node in written])


class Outbound(Base):
    async def test_the_answer_goes_into_the_thread_of_the_comment_and_marks_it_answered(self):
        adapter = self.make()
        self.reader.batches = [[comment("c2", "e agora?", parent="c1")]]
        await adapter.tick()
        result = await adapter.send("ENG-123", "Já vi.", reply_to="c2", metadata=FINAL)
        self.assertTrue(result.success)
        self.assertEqual(self.poster.calls, [("c2", "c1", "Já vi.")])
        self.assertEqual(self.state.state("c2"), "answered")

    async def test_an_answer_without_an_anchor_goes_to_the_waiting_comment_then_to_the_last_thread(self):
        adapter = self.make()
        self.reader.batches = [[comment("c1")]]
        await adapter.tick()
        await adapter.send("ENG-123", "primeira", metadata=FINAL)
        await adapter.send("ENG-123", "segunda", metadata=FINAL)
        self.assertEqual([call[:2] for call in self.poster.calls], [("c1", "c1"), ("c1", "c1")])

    async def test_an_answer_marks_only_the_comment_it_answers(self):
        adapter = self.make()
        self.reader.batches = [[comment("c1"), comment("c2")]]
        await adapter.tick()
        await adapter.send("ENG-123", "respondi ao primeiro", reply_to="c1", metadata=FINAL)
        self.assertEqual((self.state.state("c1"), self.state.state("c2")), ("answered", "claimed"))
        await adapter.send("ENG-123", "e ao segundo", reply_to="c2", metadata=FINAL)
        self.assertEqual((self.state.state("c1"), self.state.state("c2")), ("answered", "answered"))
        self.assertEqual([call[0] for call in self.poster.calls], ["c1", "c2"])

    async def test_a_comment_waiting_behind_an_answered_one_comes_back_after_a_restart(self):
        adapter = self.make()
        self.reader.batches = [[comment("c1"), comment("c2")]]
        await adapter.tick()
        await adapter.send("ENG-123", "respondi ao primeiro", reply_to="c1", metadata=FINAL)  # the gateway dies before the turn of c2
        self.state.close()
        # A new process: no injected runtime, so connect() opens the SQLite file again (the path of the first one).
        restarted = adapter_mod.LinearChatAdapter(PlatformConfig(enabled=True, extra=dict(EXTRA)), now=lambda: T0)
        with mock.patch.dict(os.environ, {**ENV, "HERMES_HOME": self.tmp.name}), \
                mock.patch.object(adapter_mod.lc, "build_client", return_value=None), \
                mock.patch.object(adapter_mod.lc, "ChatReader", return_value=self.reader):
            self.assertTrue(await restarted.connect())
        self.addAsyncCleanup(restarted.disconnect)
        self.assertIsNot(restarted._state, self.state, "the restart opened its own connection to the file")
        self.assertEqual(restarted._state.state("c1"), "answered")
        self.assertIsNone(restarted._state.state("c2"), "c2 had no answer: it is read again")

    async def test_the_reply_is_marked_as_possibly_out_before_it_is_posted_so_a_crash_does_not_repeat_it(self):
        """A restart between the post and answered() used to release the comment and answer it a second time."""
        adapter = self.make()
        self.reader.batches = [[comment("c1")]]
        await adapter.tick()
        seen = []
        post = self.poster.reply

        def crash_after_posting(target, body, session=None):
            seen.append(self.state.state(target.id))
            post(target, body)
            raise RuntimeError("the process dies after the post and before answered()")

        self.poster.reply = crash_after_posting
        with self.assertRaises(RuntimeError):
            await adapter.send("ENG-123", "oi", reply_to="c1", metadata=FINAL)
        self.assertEqual(seen, ["posting"])
        self.assertEqual(self.state.release_unanswered(), 0, "a restart does not give the comment back")
        self.assertEqual(self.state.state("c1"), "posting")

    async def test_an_answer_linear_refused_goes_out_on_the_next_cycle(self):
        for failure in (ls.SourceError("Linear answered HTTP 429 RATELIMITED", retry_after=3, nothing_created=True), ls.LinearAuthError("rejected")):
            with self.subTest(failure=str(failure)):
                self.setUp()
                adapter = self.make()
                self.reader.batches = [[comment("c1")]]
                await adapter.tick()
                self.poster.fail = [failure, failure]
                with mock.patch("asyncio.sleep", mock.AsyncMock()):  # Hermes' own retry would wait and use up the failures
                    result = await adapter._send_with_retry("ENG-123", "oi", reply_to="c1", metadata=FINAL)
                self.assertFalse(result.success)
                self.assertEqual(self.state.state("c1"), "claimed", "a restart runs the turn again")
                adapter._now = lambda: T0 + timedelta(seconds=3)
                await adapter.tick()  # refused again
                self.assertEqual(self.poster.calls, [])
                adapter._now = lambda: T0 + timedelta(seconds=6)
                await adapter.tick()
                await adapter.tick()
                self.assertEqual(self.poster.calls, [("c1", "c1", "oi")])
                self.assertEqual(self.state.state("c1"), "answered")

    async def test_a_question_does_not_go_to_the_thread_of_an_answer_that_waits_to_be_posted(self):
        adapter = self.make()
        self.reader.batches = [[comment("c1")], [comment("c2")]]
        await adapter.tick()
        refused = ls.SourceError("down", nothing_created=True)
        self.poster.fail = [refused, refused]
        await adapter.send("ENG-123", "oi", reply_to="c1", metadata=FINAL)
        await adapter.tick()  # refused again; c2's turn starts
        await adapter.send("ENG-123", "Posso apagar?", metadata=INTERIM)
        self.assertEqual([to for to, _, _ in self.poster.calls], ["c2"])
        self.assertEqual(self.reader.kept[-1], comment("c1").created_at, "a restart still reads c1 again")

    async def test_an_answer_never_goes_to_another_thread_however_many_comments_came_after_its_own(self):
        """the anchor of c1 left the cache, and its answer went to the thread of c2."""
        for refusals in (0, 2):  # a turn that takes long; an answer Linear refused, and again on the next cycle
            with self.subTest(refusals=refusals):
                self.setUp()
                adapter = self.make()
                many = [comment(f"x{n}", issue=f"ENG-{n}") for n in range(adapter_mod.KNOWN_MAX + 1)]
                self.reader.batches = [[comment("c1")], [comment("c2"), *many]]
                self.poster.fail = [ls.SourceError("down", nothing_created=True) for _ in range(refusals)]
                await adapter.tick()
                if refusals:
                    await adapter.send("ENG-123", "resposta de c1", reply_to="c1", metadata=FINAL)
                await adapter.tick()
                if not refusals:
                    await adapter.send("ENG-123", "resposta de c1", reply_to="c1", metadata=FINAL)
                await adapter.tick()
                await adapter.tick()
                self.assertEqual(self.poster.calls, [("c1", "c1", "resposta de c1")])
                self.assertEqual([self.state.state(id_) for id_ in ("c1", "c2")], ["answered", "claimed"])

    async def test_an_answer_linear_never_takes_is_given_up_after_an_hour(self):
        adapter = self.make()
        self.reader.batches = [[comment("c1")]]
        await adapter.tick()
        self.poster.fail = [ls.SourceError("HTTP 400", nothing_created=True) for _ in range(20)]
        await adapter.send("ENG-123", "oi", reply_to="c1", metadata=FINAL)
        for minutes in (30, 59, 61, 90, 120):
            adapter._now = lambda minutes=minutes: T0 + timedelta(minutes=minutes)
            await adapter.tick()
        self.assertEqual(len(self.poster.fail), 17, "the send and the cycles at 30 and 59 minutes")
        self.assertIsNone(self.reader.kept[-1], "it does not hold the cursor either")

    async def test_an_answer_that_waited_an_hour_is_not_posted_when_linear_is_back(self):
        """Linear took no reads from minute 59 to 61, then the old answer went out."""
        adapter = self.make()
        self.reader.batches = [[comment("c1")]]
        await adapter.tick()
        self.poster.fail = [ls.SourceError("down", nothing_created=True)]
        await adapter.send("ENG-123", "oi", reply_to="c1", metadata=FINAL)
        adapter._now = lambda: T0 + timedelta(minutes=61)
        await adapter.tick()
        await adapter.tick()
        self.assertEqual((self.poster.calls, adapter._unsent), ([], {}))

    async def test_a_refused_answer_waits_as_long_as_linear_asked_and_holds_nobody_else(self):
        adapter = self.make()
        self.reader.batches = [[comment("c1")], [comment("c2", issue="ENG-2")]]
        await adapter.tick()
        self.poster.fail = [ls.SourceError("HTTP 429", nothing_created=True, retry_after=300)]
        await adapter.send("ENG-123", "resposta de c1", reply_to="c1", metadata=FINAL)
        for seconds in (10, 299):
            adapter._now = lambda seconds=seconds: T0 + timedelta(seconds=seconds)
            await adapter.tick()
            self.assertEqual(self.poster.calls, [], f"{seconds} s")
        self.assertEqual(self.state.state("c2"), "claimed", "the other conversation went on")
        adapter._now = lambda: T0 + timedelta(seconds=300)
        await adapter.tick()
        self.assertEqual(self.poster.calls, [("c1", "c1", "resposta de c1")])

    async def test_after_a_real_429_each_answer_goes_out_once_in_the_session_it_was_asked_in(self):
        """Over the transport: reader, client and poster are the real ones."""
        api, tick = self._real_reader()
        self.poster = chat.ChatPoster(self.reader._comments._client)
        adapter = self.make()
        await tick(adapter, 0)
        api.prompts = [core.prompt("p1", root="c1"), core.prompt("p2", issue="ENG-2", root="c2")]
        await tick(adapter, 10)
        for target in list(adapter._known.values()):
            await adapter._think(target)
        api.activities.clear()
        adapter._now = lambda: T0 + timedelta(seconds=10)
        api.fail = [core.rate_limit({"retry-after": "60"})]
        await adapter.send("ENG-123", "resposta de p1", reply_to="p1", metadata=FINAL)
        await adapter.send("ENG-2", "resposta de p2", reply_to="p2", metadata=FINAL)
        for seconds in (20, 69, 70, 80):
            adapter._now = lambda seconds=seconds: T0 + timedelta(seconds=seconds)
            await tick(adapter, seconds)
            if seconds < 70:
                self.assertEqual((api.activities, api.created), ([], []), f"{seconds} s")
        self.assertEqual([(a["agentSessionId"], a["content"]["body"]) for a in api.activities],
                         [("session-of-p1", "resposta de p1"), ("session-of-p2", "resposta de p2")])
        self.assertEqual(api.created, [])
        self.assertEqual([self.state.state(id_) for id_ in ("p1", "p2")], ["answered", "answered"])

    async def test_a_shorter_wait_never_cuts_a_longer_one(self):
        adapter = self.make()
        self.reader.batches = [[comment("c1")], ls.SourceError("HTTP 429", retry_after=60)]
        await adapter.tick()
        self.poster.fail = [ls.SourceError("HTTP 429", nothing_created=True, retry_after=300)]
        await adapter.send("ENG-123", "resposta de c1", reply_to="c1", metadata=FINAL)
        with self.assertRaises(ls.SourceError):
            await adapter.tick()
        for seconds, posted in ((299, 0), (300, 1)):
            adapter._now = lambda seconds=seconds: T0 + timedelta(seconds=seconds)
            await adapter.tick()
            self.assertEqual(len(self.poster.calls), posted, f"{seconds} s")

    async def test_what_was_written_in_a_session_is_settled_there_even_without_the_thinking_sign(self):
        for answered in (True, False):
            with self.subTest(answered=answered):
                adapter = self.make()
                self.poster.think_fails = ls.SourceError("down")
                id_ = f"p{answered}"
                self.reader.batches = [[replace(comment(id_), session="s-own")]]
                await adapter.tick()
                await adapter.on_processing_start(self.events[-1])
                if answered:
                    await adapter.send("ENG-123", "resposta", reply_to=id_, metadata=FINAL)
                await adapter.on_processing_complete(self.events[-1], ProcessingOutcome.SUCCESS)
                self.assertEqual((self.poster.sessions, self.poster.gave_up), (["s-own"], [] if answered else ["s-own"]))

    async def test_the_wait_a_read_was_asked_for_holds_the_answers_too(self):
        adapter = self.make()
        self.reader.batches = [[comment("c1")], ls.SourceError("HTTP 429", retry_after=60)]
        await adapter.tick()
        with self.assertRaises(ls.SourceError):
            await adapter.tick()
        await adapter.send("ENG-123", "resposta de c1", reply_to="c1", metadata=FINAL)
        self.assertEqual(self.poster.calls, [])
        adapter._now = lambda: T0 + timedelta(seconds=60)
        await adapter.tick()
        self.assertEqual(self.poster.calls, [("c1", "c1", "resposta de c1")])

    async def test_the_wait_linear_asked_for_holds_every_write_because_the_limit_is_the_apps(self):
        adapter = self.make()
        self.reader.batches = [[comment("c1"), comment("c2", issue="ENG-2"), comment("c3", issue="ENG-3")]]
        await adapter.tick()
        self.poster.fail = [ls.SourceError("HTTP 429", nothing_created=True, retry_after=300)]
        await adapter.send("ENG-123", "resposta de c1", reply_to="c1", metadata=FINAL)
        await adapter.send("ENG-2", "resposta de c2", reply_to="c2", metadata=FINAL)
        note = await adapter.send("ENG-3", "posso apagar?", reply_to="c3", metadata={})
        self.assertEqual((self.poster.calls, note.success, note.retry_after), ([], False, 300.0))
        adapter._now = lambda: T0 + timedelta(seconds=300)
        await adapter.tick()
        self.assertEqual([body for _, _, body in self.poster.calls], ["resposta de c1", "resposta de c2"])

    async def test_a_notice_does_not_go_to_the_thread_of_an_answer_that_is_refused_again(self):
        adapter = self.make()
        self.reader.batches = [[comment("c1")], [comment("c2")]]
        await adapter.tick()
        self.poster.fail = [ls.SourceError("down", nothing_created=True) for _ in range(2)]
        await adapter.send("ENG-123", "resposta de c1", reply_to="c1", metadata=FINAL)
        await adapter.tick()
        await adapter.send("ENG-123", "resposta de c2", reply_to="c2", metadata=FINAL)
        self.poster.fail = [ls.SourceError("down", nothing_created=True)]
        await adapter.tick()
        await adapter.send("ENG-123", "reiniciando", metadata={})
        self.assertEqual([to for to, _, _ in self.poster.calls], ["c2", "c2"])

    async def test_a_cycle_during_the_post_does_not_move_the_cursor_past_the_comment(self):
        api, tick = self._real_reader()
        adapter = self.make()
        await tick(adapter, 0)
        api.comments = [core.node("c1", at=T0 + timedelta(seconds=5))]
        await tick(adapter, 10)
        self.state.posting("c1")
        await tick(adapter, 1200)
        self.assertLessEqual(self.state.cursor(), T0 + timedelta(seconds=5))

    async def test_a_comment_whose_turn_ended_without_an_answer_is_read_again_by_a_restart(self):
        api, tick = self._real_reader()
        adapter = self.make()
        await tick(adapter, 0)
        api.comments = [core.node("c1", at=T0 + timedelta(seconds=5))]
        await tick(adapter, 10)
        adapter._forget(adapter._known["c1"])  # the turn is over; nothing was posted
        await tick(adapter, 1200)
        self.state.release_unanswered()
        self.events.clear()
        await tick(self.make(), 1210)
        self.assertEqual([event.message_id for event in self.events], ["c1"])

    async def test_an_anchor_nobody_knows_is_refused_not_guessed(self):
        adapter = self.make()
        self.reader.batches = [[comment("c1")]]
        await adapter.tick()
        self.assertFalse((await adapter.send("ENG-123", "de quem?", reply_to="c0", metadata=FINAL)).success)
        self.assertEqual((self.poster.calls, self.state.state("c1")), ([], "claimed"))

    async def test_hermes_never_sends_an_answer_again_on_its_own(self):
        """Its delivery ledger and its restart resume would: without the thread, and without knowing what ChatState knows."""
        from gateway import delivery_ledger

        adapter = self.make()
        _, _, settle, _ = self._real_gateway(adapter)
        self.reader.batches = [[comment("c1")]]
        self.poster.fail = [ls.SourceError("Linear answered HTTP 502")]
        with mock.patch.object(delivery_ledger, "_start_time", lambda pid: 1):  # read from /proc, which macOS does not have
            await adapter.tick()
            await settle()
            self.assertEqual(self.poster.fail, [], "the answer was tried")
            self.assertEqual(delivery_ledger.sweep_failed_for_runtime("linearchat", time.time() + 3600), [])

    async def test_an_answer_with_a_picture_or_a_file_is_one_comment(self):
        for text in ("pronto ![g](https://x.dev/a.png)", "pronto\nMEDIA:/tmp/rel.pdf"):
            with self.subTest(text=text):
                self.setUp()
                adapter = self.make()
                self._real_gateway(adapter)

                async def turn(event, text=text):
                    return text

                adapter.set_message_handler(turn)
                self.reader.batches = [[comment("c1")]]
                await adapter.tick()
                await asyncio.gather(*adapter._background_tasks)
                self.assertEqual(len(self.poster.calls), 1, self.poster.calls)
                self.assertIn("pronto", self.poster.calls[0][2])

    async def test_an_answer_without_an_anchor_goes_to_the_next_waiting_comment_after_the_first_was_answered(self):
        adapter = self.make()
        self.reader.batches = [[comment("c1"), comment("c2")]]
        await adapter.tick()
        await adapter.send("ENG-123", "primeira", reply_to="c1", metadata=FINAL)
        await adapter.send("ENG-123", "segunda", metadata=FINAL)
        self.assertEqual([call[0] for call in self.poster.calls], ["c1", "c2"])
        self.assertEqual(self.state.state("c2"), "answered")

    async def test_an_answer_posted_after_the_state_file_closed_is_still_a_success(self):
        adapter = self.make()
        self.reader.batches = [[comment("c1")]]
        await adapter.tick()
        self.state.close()  # disconnect() closes it while a turn is in flight
        result = await adapter.send("ENG-123", "oi", reply_to="c1", metadata=FINAL)
        self.assertTrue(result.success, "the comment is already in Linear: reporting failure would make the gateway post it again")
        self.assertEqual(len(self.poster.calls), 1)

    async def test_an_answer_with_no_thread_to_go_to_is_refused_not_posted(self):
        adapter = self.make()
        result = await adapter.send("ENG-9", "ninguém perguntou", metadata=FINAL)
        self.assertFalse(result.success)
        self.assertEqual(self.poster.calls, [])

    async def test_a_post_that_may_have_reached_linear_is_not_retried_and_the_comment_stays_posting(self):
        """A timeout (or a 5xx, or an unreadable reply) can come after Linear created the comment: sending again, by the
        gateway's retry or by a restart that reads the comment as new, would answer twice. A reply too few beats one too many."""
        adapter = self.make()
        failures = [ls.SourceError("Linear is unreachable (TimeoutError)"), ls.SourceError("Linear answered HTTP 502", retry_after=3),
                    ls.SourceError("Linear did not confirm the reply")]
        for number, failure in enumerate(failures):
            id_ = f"c{number}"
            adapter._now = lambda number=number: T0 + timedelta(minutes=number)  # past the wait the case before asked for
            with self.subTest(failure=str(failure)):
                self.reader.batches = [[comment(id_)]]
                await adapter.tick()
                self.poster.fail = [failure]
                result = await adapter.send("ENG-123", "oi", reply_to=id_, metadata=FINAL)
                self.assertFalse(result.success)
                self.assertFalse(result.retryable, "the gateway must not send it again")
                self.assertEqual(self.state.state(id_), "posting")
                self.assertEqual(self.state.release_unanswered(), 0, "a restart does not give the comment back")
                self.assertEqual(self.state.state(id_), "posting")
                self.assertFalse(self.state.claim(id_, T0), "the reader cannot offer it again either")
        self.assertEqual(self.poster.calls, [])

    async def test_a_timeout_through_the_real_client_ends_in_posting_with_one_attempt_only(self):
        """The whole path: the opener times out after the request left; one attempt, no retry, no return after a restart."""
        posts = []

        class Token:
            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def read(self):
                return b'{"access_token": "t", "expires_in": 3600}'

        def opener(req, timeout=None):
            if req.full_url.endswith("/oauth/token"):
                return Token()
            posts.append(req.full_url)
            raise TimeoutError("timed out")

        client = chat.build_client("id", "secret", opener=opener, now=lambda: T0)
        self.poster = chat.ChatPoster(client)
        adapter = self.make()
        self.reader.batches = [[comment("c1"), comment("c2")]]
        await adapter.tick()
        result = await adapter.send("ENG-123", "oi", reply_to="c1", metadata=FINAL)
        self.assertEqual((result.success, result.retryable), (False, False))
        self.assertEqual(len(posts), 1)
        self.assertEqual(self.state.state("c1"), "posting")
        self.assertEqual(self.state.release_unanswered(), 1, "only c2, still waiting for its own answer, comes back")
        self.assertEqual(self.state.state("c1"), "posting")
        # the dead comment no longer takes the next answer that names no anchor
        self.poster = FakePoster()
        adapter._poster = self.poster
        self.assertTrue((await adapter.send("ENG-123", "e o outro", metadata=FINAL)).success)
        self.assertEqual([call[0] for call in self.poster.calls], ["c2"])

    async def test_the_error_of_a_failed_post_names_no_credential(self):
        adapter = self.make()
        self.reader.batches = [[comment("c1")]]
        await adapter.tick()
        self.poster.fail = [ls.LinearAuthError("Linear rejected the app credentials (HTTP 401)")]
        result = await adapter.send("ENG-123", "oi", reply_to="c1", metadata=FINAL)
        self.assertFalse(result.success)
        self.assertNotIn("app-secret", str(result.error))

    async def test_a_setup_notice_of_the_gateway_never_becomes_a_comment(self):
        """Hermes nudges "no home channel" on the first message of every session, and here each issue is a session: posted, it is
        read as the agent's answer and marks the comment answered before the real one. Driven through Hermes' real delivery."""
        gateway_run_stub(self, self.tmp.name)
        sys.modules["gateway.run"]._is_slack_ignored_channel = lambda *a: False
        from gateway.run_notifications import GatewayNotificationsMixin

        with mock.patch.dict(os.environ, {**ENV, "HERMES_HOME": self.tmp.name}):
            adapter = self.make(extra=adapter_mod.env_enablement())
        self.reader.batches = [[comment()]]
        await adapter.tick()

        class Runner(GatewayNotificationsMixin):
            config = None
            def _delivery_adapter_for(self, source): return adapter
            def _thread_metadata_for_source(self, source, anchor=None): return {}

        await Runner()._deliver_platform_notice(self.events[0].source, "Nenhum canal principal está definido")
        self.assertEqual(self.poster.calls, [])
        self.assertEqual(self.state.state("c1"), "claimed", "the comment still waits for its answer")
        await adapter.send("ENG-123", "resposta", reply_to="c1", metadata=FINAL)
        self.assertEqual([body for _, _, body in self.poster.calls], ["resposta"])

    async def test_a_question_in_the_middle_of_a_turn_is_posted_but_is_not_the_answer(self):
        """Hermes marks what is not the final answer of a turn (an approval, a question) with ``_interim_send``."""
        adapter = self.make()
        self.reader.batches = [[comment()]]
        await adapter.tick()
        self.assertTrue((await adapter.send("ENG-123", "posso apagar?", metadata=INTERIM)).success)
        self.assertEqual(self.state.state("c1"), "claimed", "a restart now must read the comment again")
        await adapter.send("ENG-123", "resposta", reply_to="c1", metadata=FINAL)
        self.assertEqual([body for _, _, body in self.poster.calls], ["posso apagar?", "resposta"])
        self.assertEqual(self.state.state("c1"), "answered")

    async def test_an_approval_request_is_announced_without_the_command(self):
        """Everyone who can open the issue reads the thread, and a comment cannot approve anything."""
        adapter = self.make()
        self.reader.batches = [[comment()]]
        await adapter.tick()
        self.assertTrue((await adapter.send("ENG-123", "Run `deploy --all`? Reply /approve", metadata={**INTERIM, "is_approval_prompt": True})).success)
        self.assertEqual([body for _, _, body in self.poster.calls], [chat.TEXTS["en"]["approval"]])
        self.assertEqual(self.state.state("c1"), "claimed", "its answer is still to come")

    async def test_an_approval_asked_after_the_answer_is_announced_too_and_its_command_is_not_logged(self):
        adapter = self.make()
        self.reader.batches = [[comment()]]
        await adapter.tick()
        await adapter.send("ENG-123", "done", metadata=FINAL)
        with self.assertNoLogs(chat.logger, logging.INFO), self.assertNoLogs(adapter_mod.logger, logging.INFO):
            await adapter.send("ENG-123", "Run `deploy --all`? Reply /approve", metadata={**INTERIM, "is_approval_prompt": True})
        self.assertEqual([body for _, _, body in self.poster.calls], ["done", chat.TEXTS["en"]["approval"]])

    async def test_a_question_refused_for_the_credentials_can_be_retried_like_an_answer(self):
        adapter = self.make()
        self.reader.batches = [[comment()]]
        await adapter.tick()
        self.poster.fail = [ls.LinearAuthError("no")]
        result = await adapter.send("ENG-123", "Qual repositório?", metadata=INTERIM)
        self.assertEqual((result.success, result.retryable), (False, True))

    async def test_a_question_that_hit_a_rate_limit_waits_what_linear_asked(self):
        adapter = self.make()
        self.reader.batches = [[comment()]]
        await adapter.tick()
        self.poster.fail = [ls.SourceError("rate limited", 7, nothing_created=True)]
        result = await adapter.send("ENG-123", "Qual repositório?", metadata=INTERIM)
        self.assertEqual((result.retryable, result.retry_after), (True, 7.0))

    async def test_an_unmarked_notice_before_the_answer_does_not_settle_the_comment(self):
        """A suspended session is reset with a bare ``adapter.send``, no marker at all."""
        adapter = self.make()
        self.reader.batches = [[comment()]]
        await adapter.tick()
        await adapter.send("ENG-123", "sessão reiniciada", metadata={})
        self.assertEqual(self.state.state("c1"), "claimed")

    async def test_a_question_that_may_have_reached_linear_is_not_retried_and_the_comment_still_waits(self):
        adapter = self.make()
        self.reader.batches = [[comment()]]
        await adapter.tick()
        self.poster.fail = [ls.SourceError("timeout")]
        result = await adapter.send("ENG-123", "posso apagar?", metadata=INTERIM)
        self.assertEqual((result.success, result.retryable), (False, False))
        self.assertEqual(self.state.state("c1"), "claimed")

    async def test_the_notice_hermes_sends_after_the_answer_is_not_posted(self):
        """The self-improvement review ("Skill x modified") goes out through ``send`` once the answer was delivered."""
        adapter = self.make()
        self.reader.batches = [[comment()]]
        await adapter.tick()
        await adapter.send("ENG-123", "resposta", reply_to="c1", metadata=FINAL)
        self.assertTrue((await adapter.send("ENG-123", "Skill modificada", metadata=INTERIM)).success)
        self.assertEqual([body for _, _, body in self.poster.calls], ["resposta"])

    async def test_hermes_does_not_send_again_an_answer_that_may_have_arrived(self):
        """Hermes' own retry, not ``send`` alone: it reads the error text too, and falls back to plain text."""
        for n, error in enumerate(("Linear answered HTTP 502", "Linear is unreachable (ConnectionResetError)", "Linear is unreachable (TimeoutError)")):
            with self.subTest(error):
                adapter = self.make()
                self.reader.batches = [[comment(f"c{n}")]]
                await adapter.tick()
                self.poster.fail = [ls.SourceError(error)]
                with mock.patch("gateway.platforms.base.asyncio.sleep", mock.AsyncMock()):
                    result = await adapter._send_with_retry("ENG-123", "resposta", reply_to=f"c{n}", metadata=dict(FINAL))
                self.assertFalse(result.success)
                self.assertEqual(self.poster.calls, [])

    async def test_the_adapter_does_not_claim_to_edit_messages(self):
        adapter = self.make()
        self.assertIs(adapter.SUPPORTS_MESSAGE_EDITING, False)
        info = await adapter.get_chat_info("ENG-123")
        self.assertEqual(info["type"], "dm")


class Thinking(Base):
    """The turn shows as Linear's own agent session, from the start of the turn to its answer."""

    async def started(self, id_="c1"):
        adapter = self.make()
        self.reader.batches = [[comment(id_)]]
        await adapter.tick()
        event = types.SimpleNamespace(message_id=id_, source=types.SimpleNamespace(chat_id="ENG-123"))
        await adapter.on_processing_start(event)
        return adapter, event

    async def test_the_turn_shows_as_thinking_and_its_answer_goes_through_the_session(self):
        adapter, event = await self.started()
        self.assertEqual(self.poster.thoughts, ["c1"])
        await adapter.send("ENG-123", "Oi!", reply_to="c1", metadata=FINAL)
        await adapter.on_processing_complete(event, ProcessingOutcome.SUCCESS)
        self.assertEqual((self.poster.sessions, self.poster.gave_up), (["s-c1"], []))

    async def test_a_question_in_the_middle_of_the_turn_does_not_end_the_session(self):
        adapter, _ = await self.started()
        await adapter.send("ENG-123", "Qual repositório?", reply_to="c1", metadata=INTERIM)
        await adapter.send("ENG-123", "Pronto.", reply_to="c1", metadata=FINAL)
        self.assertEqual(self.poster.sessions, [None, "s-c1"])

    async def test_without_a_session_the_answer_is_a_plain_comment(self):
        for id_, failure in (("c1", ls.SourceError("down")), ("c2", ls.LinearAuthError("no"))):
            self.poster.think_fails = failure
            adapter, _ = await self.started(id_)
            self.assertTrue((await adapter.send("ENG-123", "Oi!", reply_to=id_, metadata=FINAL)).success)
        self.assertEqual(self.poster.sessions, [None, None])

    async def test_a_turn_that_ends_without_an_answer_does_not_stay_thinking(self):
        for id_, outcome in (("c1", ProcessingOutcome.FAILURE), ("c2", ProcessingOutcome.SUCCESS)):  # success: an empty or silent answer
            adapter, event = await self.started(id_)
            await adapter.on_processing_complete(event, outcome)
        self.assertEqual(self.poster.gave_up, ["s-c1", "s-c2"])

    async def test_a_turn_that_asked_the_owner_to_comment_again_is_not_run_again_by_a_restart(self):
        adapter, event = await self.started()
        await adapter.on_processing_complete(event, ProcessingOutcome.SUCCESS)
        self.assertEqual(self.state.state("c1"), "answered")
        self.assertEqual(adapter._pending, {})

    async def test_a_question_after_a_turn_without_an_answer_does_not_go_to_its_thread(self):
        """Linear is down: the session does not open, or does not close. The comment is over all the same."""
        for think_fails, give_up_fails in ((ls.SourceError("down"), None), (None, ls.SourceError("down"))):
            with self.subTest(think_fails=think_fails, give_up_fails=give_up_fails):
                self.setUp()
                self.poster.think_fails, self.poster.give_up_fails = think_fails, give_up_fails
                adapter, event = await self.started("c1")
                await adapter.on_processing_complete(event, ProcessingOutcome.SUCCESS)
                self.assertEqual(self.state.state("c1"), "claimed", "a restart still answers it")
                self.reader.batches = [[comment("c2")]]
                await adapter.tick()
                await adapter.send("ENG-123", "Posso apagar?", metadata=INTERIM)
                self.assertEqual([to for to, _, _ in self.poster.calls], ["c2"])

    async def test_an_answer_that_waits_to_be_posted_keeps_the_session_and_ends_it_later(self):
        adapter, event = await self.started()
        self.poster.fail = [ls.SourceError("down", nothing_created=True)]
        await adapter.send("ENG-123", "Oi!", reply_to="c1", metadata=FINAL)
        await adapter.on_processing_complete(event, ProcessingOutcome.FAILURE)
        self.assertEqual((self.poster.gave_up, self.state.state("c1")), ([], "claimed"), "the owner is not asked to comment again")
        await adapter.tick()
        self.assertEqual((self.poster.calls, self.poster.sessions), ([("c1", "c1", "Oi!")], ["s-c1"]))

    async def test_a_waiting_comment_asks_to_show_as_thinking_only_after_the_wait_linear_asked_for(self):
        adapter, _ = await self.started()
        asked = []

        def think(target):
            asked.append(target.id)
            raise ls.SourceError("HTTP 429", retry_after=300, nothing_created=True)

        self.poster.think = think
        with mock.patch.object(adapter, "_turn_running", return_value=True):
            self.reader.batches = [[comment("c2")]]
            for seconds in (0, 10, 299, 300):
                adapter._now = lambda seconds=seconds: T0 + timedelta(seconds=seconds)
                await adapter.tick()
        self.assertEqual(asked, ["c2", "c2"], "at 0 and at 300 seconds")

    async def test_a_session_that_could_not_close_during_the_wait_closes_after_it(self):
        adapter, event = await self.started()
        self.poster.fail = [ls.SourceError("Linear answered HTTP 502", retry_after=30)]
        await adapter.send("ENG-123", "Oi!", reply_to="c1", metadata=FINAL)
        await adapter.on_processing_complete(event, ProcessingOutcome.FAILURE)
        await adapter.tick()
        self.assertEqual(self.poster.gave_up, [], "Linear asked to wait")
        adapter._now = lambda: T0 + timedelta(seconds=30)
        await adapter.tick()
        await adapter.tick()
        self.assertEqual((self.poster.gave_up, adapter._sessions), (["s-c1"], {}))

    async def test_an_answer_given_up_after_an_hour_does_not_leave_the_thread_thinking(self):
        adapter, event = await self.started()
        self.poster.fail = [ls.SourceError("HTTP 429", nothing_created=True, retry_after=300)]
        await adapter.send("ENG-123", "Oi!", reply_to="c1", metadata=FINAL)
        await adapter.on_processing_complete(event, ProcessingOutcome.FAILURE)
        await adapter.tick()
        self.assertEqual(self.poster.gave_up, [], "it still waits")
        adapter._now = lambda: T0 + timedelta(minutes=61)
        await adapter.tick()
        self.assertEqual((self.poster.gave_up, self.poster.calls, adapter._sessions), (["s-c1"], [], {}))

    async def test_a_turn_the_gateway_interrupts_to_restart_is_left_for_the_next_start(self):
        """The drain timed out: Hermes drops what the turn had and ends it as a success without text, not as cancelled."""
        adapter, event = await self.started()
        adapter.gateway_runner = types.SimpleNamespace(_draining=True)
        await adapter.on_processing_complete(event, ProcessingOutcome.SUCCESS)
        self.assertEqual((self.poster.gave_up, self.state.state("c1")), ([], "claimed"))

    async def test_an_answer_the_next_cycle_cannot_confirm_does_not_leave_the_thread_thinking(self):
        adapter, event = await self.started()
        self.poster.fail = [ls.SourceError("down", nothing_created=True), ls.SourceError("Linear answered HTTP 502")]
        await adapter.send("ENG-123", "Oi!", reply_to="c1", metadata=FINAL)
        await adapter.on_processing_complete(event, ProcessingOutcome.FAILURE)
        await adapter.tick()
        self.assertEqual((self.poster.gave_up, self.poster.calls, adapter._sessions), (["s-c1"], [], {}))

    async def test_a_turn_no_comment_started_touches_neither_the_answered_thread_nor_the_waiting_one(self):
        """E.g. the notice of a background process: Hermes runs it in the same conversation, with no message id."""
        internal = types.SimpleNamespace(message_id=None, source=types.SimpleNamespace(chat_id="ENG-123"))
        for answered in (True, False):
            with self.subTest(answered=answered):
                self.setUp()
                adapter, event = await self.started()
                if answered:
                    await adapter.send("ENG-123", "Oi!", reply_to="c1", metadata=FINAL)
                    await adapter.on_processing_complete(event, ProcessingOutcome.SUCCESS)
                before = (list(self.poster.thoughts), dict(adapter._sessions), {key: dict(value) for key, value in adapter._pending.items()})
                await adapter.on_processing_start(internal)
                await adapter.on_processing_complete(internal, ProcessingOutcome.SUCCESS)
                self.assertEqual((self.poster.thoughts, adapter._sessions, adapter._pending), before)

    async def test_a_turn_is_over_even_when_its_comment_left_the_cache(self):
        adapter, event = await self.started()
        adapter._known.clear()
        await adapter.on_processing_complete(event, ProcessingOutcome.SUCCESS)
        self.assertEqual(adapter._pending, {})

    async def test_a_cancelled_turn_shows_no_error_because_the_next_start_answers_it(self):
        adapter, event = await self.started()
        await adapter.on_processing_complete(event, ProcessingOutcome.CANCELLED)
        self.assertEqual(self.poster.gave_up, [])


class Permission(Base):
    def test_a_linear_turn_gets_the_toolsets_telegram_has(self):
        explicit = {"platform_toolsets": {"telegram": ["web", "terminal"], "linearchat": ["everything"]}}
        adapter = self.make(user_config=lambda: explicit)
        self.assertEqual(adapter.toolsets_for_source(None), ["web", "terminal"])

    def test_without_a_telegram_list_it_gets_the_default_toolset_of_telegram(self):
        adapter = self.make(user_config=lambda: {})
        self.assertEqual(adapter.toolsets_for_source(None), ["hermes-telegram"])

    def test_a_config_that_cannot_be_read_gives_no_tools(self):
        """Telegram may be restricted there: its default would be more than the owner allowed."""
        with mock.patch.dict(sys.modules, {"hermes_cli.config_effective": None}), self.assertLogs(adapter_mod.logger, logging.WARNING):
            self.assertEqual(adapter_mod.LinearChatAdapter(PlatformConfig(enabled=True, extra=EXTRA)).toolsets_for_source(None), [])

    def test_the_agent_is_told_to_ask_in_its_answer(self):
        """The clarify tool waits for a reply that a Linear comment cannot give (allow_gateway_control=False)."""
        ctx = mock.Mock()
        adapter_mod.register_platform(ctx)
        self.assertIn("clarify", ctx.register_platform.call_args.kwargs["platform_hint"])

    def test_the_gateway_resolves_the_same_tools_for_the_two_platforms(self):
        from hermes_cli.tools_config import _get_platform_tools

        for config in ({}, {"platform_toolsets": {"telegram": ["web", "terminal"]}}, {"platform_toolsets": {"telegram": []}}):
            adapter = self.make(user_config=lambda config=config: config)
            override = adapter.toolsets_for_source(None)
            seen = {**config, "platform_toolsets": {**config.get("platform_toolsets", {}), "linearchat": override}}
            self.assertEqual(_get_platform_tools(seen, "linearchat"), _get_platform_tools(config, "telegram"), config)


class Lifecycle(Base):
    async def test_the_configured_scope_and_language_reach_the_client_the_turn_and_what_the_plugin_writes(self):
        adapter = adapter_mod.LinearChatAdapter(PlatformConfig(enabled=True, extra={**EXTRA, "language": "pt", "scope": "read,write"}), now=lambda: T0)
        api = core.FakeLinear()
        client = ls.LinearClient("id", "secret", api, core.Clock(T0), scope=chat.SCOPE)
        with mock.patch.dict(os.environ, {**ENV, "HERMES_HOME": self.tmp.name}), \
                mock.patch.object(adapter_mod.lc, "build_client", return_value=client) as build, mock.patch.object(adapter, "_run", mock.AsyncMock()):
            self.assertTrue(await adapter.connect())
        self.addAsyncCleanup(adapter.disconnect)
        build.assert_called_once_with("app-id", "app-secret", "read,write")
        adapter.handle_message = mock.AsyncMock()
        await adapter._dispatch(comment())
        self.assertIn("é dado", adapter.handle_message.await_args.args[0].text)
        await adapter._think(comment())
        self.assertEqual(api.activities[0]["content"]["body"], "Pensando…")

    async def test_the_wait_linear_asks_for_is_obeyed_up_to_one_hour(self):
        for asked, waited in ((400, 400), (86_400, 3600)):
            adapter, waits = self.make(), []
            adapter._stop, adapter._interval = asyncio.Event(), 10
            self.reader.batches = [ls.SourceError("HTTP 429", retry_after=asked)]

            async def wait_for(waiter, timeout):
                waiter.close()
                waits.append(timeout)
                adapter._stop.set()

            with mock.patch.object(adapter_mod.asyncio, "wait_for", wait_for):
                await adapter._run()
            self.assertEqual(waits, [waited])

    async def test_a_pause_asked_for_on_the_issue_stops_the_reads_too(self):
        real = asyncio.wait_for
        for asked, waited in ((400, 400), (86_400, 3600), (0, 10)):
            with self.subTest(asked=asked):
                self.setUp()
                adapter, waits = self.make(), []
                adapter._stop, adapter._interval = asyncio.Event(), 10
                self.reader.issue, self.reader.batches = ls.SourceError("HTTP 429", retry_after=asked), [[comment("c1")]]

                async def wait_for(waiter, timeout):
                    if timeout == adapter_mod.ISSUE_WAIT and not self.events:
                        return await real(waiter, 5)
                    waiter.close()
                    waits.append(timeout)
                    if len(waits) == 2:
                        adapter._stop.set()

                with mock.patch.object(adapter_mod.asyncio, "wait_for", wait_for):
                    await adapter._run()
                self.assertEqual(waits, [waited, 10], "and only once")

    async def test_it_refuses_to_start_unless_the_platform_allows_exactly_the_owner(self):
        for allow in ([], [STRANGER], [OWNER, STRANGER]):
            adapter = self.make(extra={**EXTRA, "allow_from": allow})
            self.assertFalse(await adapter.connect(), allow)
            self.assertEqual(self.reader.polls, 0)
            self.assertEqual(adapter._fatal_error_code, "linearchat_authz")

    async def test_it_refuses_to_start_with_an_invalid_owner_id(self):
        adapter = self.make(extra={**EXTRA, "owner_id": "some-name"})
        self.assertFalse(await adapter.connect())

    async def test_it_refuses_to_start_without_credentials(self):
        adapter = adapter_mod.LinearChatAdapter(PlatformConfig(enabled=True, extra=dict(EXTRA)))
        with mock.patch.dict(os.environ, {chat.CLIENT_ID_ENV: "", chat.CLIENT_SECRET_ENV: ""}):
            self.assertFalse(await adapter.connect())
        self.assertEqual(adapter._fatal_error_code, "linearchat_credentials")

    async def test_it_polls_dispatches_survives_a_failed_read_and_stops(self):
        adapter = self.make()
        self.reader.batches = [ls.SourceError("down"), [comment("c1")]]
        self.assertTrue(await adapter.connect())
        adapter._interval = 0.01  # the first cycle has not started yet: connect() only scheduled it
        for _ in range(200):
            if self.events:
                break
            await asyncio.sleep(0.01)
        self.assertEqual([e.message_id for e in self.events], ["c1"])
        await adapter.disconnect()
        polls = self.reader.polls
        await asyncio.sleep(0.05)
        self.assertEqual(self.reader.polls, polls, "disconnect stops the polling")

    async def test_the_first_connect_that_works_releases_the_claims_even_when_hermes_calls_it_a_reconnect(self):
        self.state.claim("c1", T0)  # left by the previous process
        with mock.patch.object(self.state, "release_unanswered", side_effect=sqlite3.OperationalError("database is locked")):
            with self.assertRaises(sqlite3.OperationalError):
                await self.make().connect()
        adapter = self.make()
        self.assertTrue(await adapter.connect(is_reconnect=True))
        self.addCleanup(adapter._task.cancel)
        self.assertIsNone(self.state.state("c1"))

    async def test_a_reconnect_inside_the_same_process_keeps_the_claims_of_turns_in_flight(self):
        self.reader.batches = [[comment("c1")]]
        adapter = self.make()
        self.assertTrue(await adapter.connect())
        self.addCleanup(adapter._task.cancel)
        while not self.events:
            await asyncio.sleep(0.01)
        again = self.make()
        self.assertTrue(await again.connect(is_reconnect=True))
        self.addCleanup(again._task.cancel)
        self.assertEqual(self.state.state("c1"), "claimed", "its answer is still coming; releasing it would answer twice")

    async def test_claims_of_a_dead_run_come_back_at_start(self):
        self.state.claim("c9", T0)
        adapter = self.make()
        self.assertTrue(await adapter.connect())
        self.assertIsNone(self.state.state("c9"))
        adapter._state = None  # keep the shared fixture open for the cleanup
        adapter._task.cancel()


TOKEN = "hlc_" + "a1" * 32


class FakeWorker:
    """The Worker's side of the socket, over a real one: ``GET /socket`` with the token."""

    def __init__(self, status=101, pongs=True):
        self.status, self.pongs, self.sockets, self.asked = status, pongs, [], []

    async def _socket(self, request):
        self.asked.append(request.headers.get("Authorization"))
        if self.status != 101:
            return web.Response(status=self.status)
        socket = web.WebSocketResponse(autoping=self.pongs)
        await socket.prepare(request)
        self.sockets.append(socket)
        async for _ in socket:
            pass
        return socket

    async def ring(self):
        await self.sockets[-1].send_str("read")

    @asynccontextmanager
    async def serve(self):
        app = web.Application()
        app.router.add_get("/socket", self._socket)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        try:
            yield f"http://127.0.0.1:{runner.addresses[0][1]}"
        finally:
            for socket in self.sockets:
                await socket.close()
            await runner.cleanup()


async def until(true, seconds=5):
    async with asyncio.timeout(seconds):
        while not true():
            await asyncio.sleep(0.005)


class Signals(Base):
    """With the Worker, a signal starts the read; the interval is for when there is no socket, and the slow check for a silent webhook."""

    def setUp(self):
        super().setUp()
        self.worker = FakeWorker()
        for name, value in {"GAP": 0.01, "REDIAL_MIN": 0.01, "REDIAL_MAX": 0.02}.items():
            patcher = mock.patch.object(adapter_mod, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    async def start(self, url, interval=30, token=TOKEN):
        adapter = self.make(extra={**EXTRA, "worker_url": url, "interval_seconds": interval})
        with mock.patch.dict(os.environ, {adapter_mod.WORKER_TOKEN_ENV: token}):
            self.assertTrue(await adapter.connect())
        self.addAsyncCleanup(adapter.disconnect)
        return adapter

    async def quiet(self, adapter):
        """Connected, and resting after the read the connection asked for (and the second one, for what was not there yet)."""
        await until(lambda: adapter._listening and self.reader.polls)
        adapter._interval = 0.01
        polls = -1
        while polls != self.reader.polls:
            polls = self.reader.polls
            await asyncio.sleep(0.1)
        adapter._interval = 30

    async def test_a_signal_starts_the_read(self):
        async with self.worker.serve() as url:
            adapter = await self.start(url)
            await self.quiet(adapter)
            self.assertEqual(self.worker.asked, [f"Bearer {TOKEN}"])
            self.reader.batches = [[comment("c1")]]
            await self.worker.ring()
            await until(lambda: self.events)
            self.assertEqual([event.message_id for event in self.events], ["c1"])

    async def test_what_came_while_the_socket_was_down_is_read_when_it_is_back(self):
        async with self.worker.serve() as url:
            adapter = await self.start(url)
            await self.quiet(adapter)
            polls = self.reader.polls
            self.reader.batches = [[], [comment("c1")]]
            await self.worker.sockets[-1].close()
            await until(lambda: self.events)
            self.assertEqual(len(self.worker.sockets), 2)
            self.assertGreaterEqual(self.reader.polls, polls + 2, "one read when it fell, one when it came back")

    async def test_without_the_socket_it_reads_at_the_interval(self):
        self.worker.status = 401
        async with self.worker.serve() as url:
            with self.assertLogs(adapter_mod.logger, "WARNING") as logs:
                adapter = await self.start(url)
                adapter._interval = 0.01
                await until(lambda: self.reader.polls > 10 and len(self.worker.asked) > 3)
            self.assertFalse(adapter._listening)
            self.assertEqual(len(logs.output), 1, "one warning per outage")
            self.assertIn("401", logs.output[0])
            self.assertNotIn(TOKEN, logs.output[0])

    async def test_without_the_token_or_the_library_it_polls_and_says_so(self):
        for token, missing in (("", {}), (TOKEN, {"aiohttp": None})):
            with self.subTest(token=bool(token)), mock.patch.dict(sys.modules, missing), self.assertLogs(adapter_mod.logger, "ERROR") as logs:
                adapter_mod._logged.clear()
                self.reader.polls = 0
                adapter = await self.start("https://worker.example", token=token)
                adapter._interval = 0.01
                await until(lambda: self.reader.polls > 3)
                await adapter.disconnect()
                self.assertEqual(len(logs.output), 1)
                self.state = chat.ChatState(Path(self.tmp.name) / "linear-chat.sqlite3")
                self.addCleanup(self.state.close)

    async def test_a_socket_that_stopped_answering_is_opened_again(self):
        self.worker.pongs = False
        with mock.patch.object(adapter_mod, "HEARTBEAT", 0.05):
            async with self.worker.serve() as url:
                await self.start(url)
                await until(lambda: len(self.worker.sockets) > 1)

    async def test_it_dials_less_and_less_until_a_connection_lasts(self):
        adapter, waits, lasts, clock = self.make(), [], [0, 0, 0, 0, 0, 0, 90, 0], [0.0]

        def session(**_):
            clock[0] += lasts.pop(0)
            raise OSError("down")

        async def sleep(seconds):
            waits.append(seconds)
            if not lasts:
                raise asyncio.CancelledError

        loop = types.SimpleNamespace(time=lambda: clock[0])
        with mock.patch.multiple(adapter_mod, REDIAL_MIN=2, REDIAL_MAX=60), mock.patch("aiohttp.ClientSession", session), \
                mock.patch.object(adapter_mod.random, "uniform", lambda low, high: 1), mock.patch.object(adapter_mod.asyncio, "sleep", sleep), \
                mock.patch.object(adapter_mod.asyncio, "get_running_loop", lambda: loop), self.assertLogs(adapter_mod.logger, "WARNING"):
            with self.assertRaises(asyncio.CancelledError):
                adapter._interval = 10
                await adapter._listen("https://worker.example", TOKEN)
        self.assertEqual(waits, [2, 4, 8, 16, 32, 60, 2, 4])

    async def test_disconnect_closes_the_socket(self):
        async with self.worker.serve() as url:
            adapter = await self.start(url)
            await until(lambda: self.worker.sockets)
            await adapter.disconnect()
            await until(lambda: self.worker.sockets[0].closed)
            await asyncio.sleep(0.1)
            self.assertEqual(len(self.worker.sockets), 1, "and does not dial again")


class Rest(Base):
    """How long ``_run`` waits after each read, and whether a signal may cut it short."""

    async def waits(self, *batches, listening=True, ends=(), before=lambda adapter: None):
        """Runs one cycle per batch; ``ends`` says which waits a signal ended."""
        adapter, seen = self.make(), []
        adapter._stop, adapter._interval, adapter._listening, adapter._worker = asyncio.Event(), 10, listening, ("https://worker.example", TOKEN)
        self.reader.batches = list(batches)
        before(adapter)

        async def rest(seconds, wakeable):
            seen.append((seconds, wakeable))
            if len(seen) == len(batches):
                adapter._stop.set()
            return len(seen) - 1 in ends

        with mock.patch.object(adapter, "_rest", rest):
            await adapter._run()
        return seen

    async def test_with_the_socket_up_only_a_slow_check_is_left(self):
        self.assertEqual(await self.waits([], []), [(adapter_mod.CHECK, True)] * 2)
        self.assertEqual(await self.waits([], [], listening=False), [(10, True)] * 2)

    async def test_a_signal_that_finds_nothing_is_followed_by_one_more_read(self):
        """Nothing says the API has the comment already when the webhook arrives."""
        self.assertEqual(await self.waits([], [], [], ends={0}), [(adapter_mod.CHECK, True), (10, True), (adapter_mod.CHECK, True)])

    async def test_a_signal_that_finds_a_comment_is_not(self):
        self.assertEqual(await self.waits([], [comment("c1")], ends={0}), [(adapter_mod.CHECK, True)] * 2)

    async def test_what_is_left_to_do_keeps_the_interval(self):
        left = {
            "held": lambda adapter: adapter._held.append(comment("c1")),
            "unsent": lambda adapter: adapter._unsent.update(c1=(comment("c1"), "x", T0)),
            "closing": lambda adapter: adapter._closing.add("c1"),
            "reader": lambda adapter: setattr(self.reader, "unfinished", True),
        }
        for name, change in left.items():
            with self.subTest(name), mock.patch.object(adapter_mod.LinearChatAdapter, "tick", mock.AsyncMock(return_value=0)):
                self.reader.unfinished = False
                self.assertEqual(await self.waits([], before=change), [(10, True)])

    async def test_no_signal_shortens_a_wait_after_a_failure_or_one_linear_asked_for(self):
        self.assertEqual(await self.waits(ls.SourceError("down")), [(20, False)])
        self.assertEqual(await self.waits(ls.SourceError("HTTP 429", retry_after=400)), [(400, False)])
        self.assertEqual(await self.waits([], before=lambda adapter: setattr(adapter, "_quiet_until", T0 + timedelta(seconds=60))), [(10, False)])

    async def test_what_is_refused_after_the_read_ends_the_slow_check(self):
        """The turn answers long after the read that started it: ``_run`` is resting, and nothing in Linear will send a signal."""
        adapter = self.make()
        self.reader.batches = [[comment("c1")]]
        await adapter.tick()
        self.poster.fail = [ls.SourceError("HTTP 502", nothing_created=True)]
        await adapter.send("ENG-123", "x", reply_to="c1", metadata=FINAL)
        self.assertTrue(adapter._wake.is_set())
        adapter._wake.clear()
        self.poster.fail = [ls.SourceError("HTTP 502", nothing_created=True)]
        await adapter.tick()
        self.assertIn("c1", adapter._unsent)
        self.assertFalse(adapter._wake.is_set(), "refused again by the cycle itself: the next one is at the interval")

    async def test_a_session_left_open_ends_the_slow_check(self):
        adapter = self.make()
        self.reader.batches = [[comment("c1")]]
        await adapter.tick()
        await adapter.on_processing_start(self.events[0])
        self.poster.give_up_fails = ls.SourceError("HTTP 429", retry_after=60)
        await adapter.on_processing_complete(self.events[0], ProcessingOutcome.FAILURE)
        self.assertEqual(adapter._closing, {"c1"})
        self.assertTrue(adapter._wake.is_set())

    async def test_a_long_wait_that_is_not_the_slow_check_reports_nothing(self):
        with self.assertNoLogs(adapter_mod.logger, "WARNING"), mock.patch.object(adapter_mod, "CHECK", 10):
            self.reader.unfinished = True
            await self.waits([], [comment("c1")])

    async def test_a_signal_that_comes_during_the_slow_check_is_not_a_missing_one(self):
        def found():
            adapter._wake.set()
            return [comment("c1")]

        polls, adapter = iter([list, found]), None

        def before(made):
            nonlocal adapter
            adapter = made
            self.reader.poll = lambda: next(polls)()

        with self.assertNoLogs(adapter_mod.logger, "WARNING"):
            await self.waits([], [], before=before)
        self.assertEqual(len(self.events), 1)

    async def test_a_comment_only_the_slow_check_found_is_reported(self):
        with self.assertLogs(adapter_mod.logger, "WARNING") as logs:
            await self.waits([], [comment("c1")])
        self.assertIn("webhook", logs.output[0])
        for id_, case in (("signalled", {"ends": {0}}), ("no-socket", {"listening": False})):
            with self.subTest(id_), self.assertNoLogs(adapter_mod.logger, "WARNING"):
                await self.waits([], [comment(id_)], **case)
                self.assertEqual(self.events[-1].message_id, id_)

    async def test_signals_in_a_row_are_one_read_per_gap(self):
        adapter = self.make()
        adapter._stop = asyncio.Event()
        adapter._wake.set()
        with mock.patch.object(adapter_mod, "GAP", 0.05):
            began = time.monotonic()
            self.assertTrue(await adapter._rest(5, True))
            self.assertGreaterEqual(time.monotonic() - began, 0.045)
            self.assertFalse(await adapter._rest(0.01, False), "not a signal")


if __name__ == "__main__":
    unittest.main()
