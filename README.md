# hermes-linear-chat

Talk to your [Hermes](https://github.com/NousResearch/hermes-agent) agent from Linear. Write a normal comment on an issue, with no
mention, and the answer comes back in the same thread, from your own Linear app.

- **No webhook, no open port, no public address.** The plugin asks the Linear API for new comments every 10 seconds.
- **Only you are answered.** Your Linear user ID is what counts, never a name.
- **One conversation per issue.** The agent remembers what was said in that issue.
- **Linear shows "Thinking…"** while the agent works, with Linear's own agent sessions.

Community plugin, not affiliated with Linear or Nous Research.

## Install

1. **Create the Linear app.** In [Settings → API → Applications](https://linear.app/settings/api/applications/new), create an OAuth app
   and turn on **client credentials tokens**. Copy the client ID and the client secret. The app reads every public team; for a private
   team, add it on the app's details page.
2. **Install the plugin.** Use the full 40-character commit you reviewed:

   ```bash
   hermes plugins install viniciustrindade/hermes-linear-chat --ref <commit> --enable
   ```

   Hermes asks for four values and saves them in its `.env`:

   | Variable | Value |
   |---|---|
   | `LINEAR_CHAT_CLIENT_ID` | the app's client ID |
   | `LINEAR_CHAT_CLIENT_SECRET` | the app's client secret |
   | `LINEAR_CHAT_OWNER_ID` | your Linear user ID: open your profile, press Cmd/Ctrl+K, choose **Copy model UUID** |
   | `LINEAR_CHAT_TEAMS` | the team keys, comma-separated: `ENG,OPS` |

3. **Restart the gateway** (`hermes gateway restart`) and comment on an issue. The log says
   `[linear-chat] reads teams ENG every 10s`.

To turn it off, run `hermes plugins disable hermes-linear-chat` and restart the gateway.

### Optional settings

| Variable | Default | What it does |
|---|---|---|
| `LINEAR_CHAT_INTERVAL` | `10` | Seconds between reads, 5 to 300 |
| `LINEAR_CHAT_LANGUAGE` | `en` | `en` or `pt`, for the few texts the plugin writes itself |
| `LINEAR_CHAT_SCOPE` | `read,write,app:assignable,app:mentionable` | Set it when another tool mints tokens for the same app: Linear replaces the credentials when the scope changes |
| `LINEAR_CHAT_IGNORE_PREFIX` | none | Comments that start with this text are not answered |

## What to know before you install

- **Network:** it calls `api.linear.app` only, as your own OAuth app, with read and write access.
- **What it writes in Linear:** in the thread you commented in, the agent's answers and questions, "Thinking…", an error note when a turn
  ends without an answer, and some notices of the gateway (a restart, a session reset). It edits and deletes nothing.
- **Who sees the answer:** everyone who can open the issue. A Linear thread is not a private chat.
- **What it stores:** `linear-chat.sqlite3` in the Hermes home, with the IDs of the comments already answered. No text of a comment.
- **What the model sees:** your comment (up to 8,000 characters), its URL, and the issue as it is now: title, state, assignee, project,
  the first five attachments (pull requests, for example), the description (3,000 characters) and the five comments before yours (800
  each), with the name of who wrote them and when. That is what lets it answer in seconds, without opening tools to find the issue. All
  of it stays in the Hermes session. If Linear does not give the issue within 10 seconds, the model gets your comment alone.
- **Other people's text reaches your agent:** whoever can write in the issue, people or integrations such as GitHub and Slack, can write
  in what the model sees. It arrives quoted and marked as data, but no mark stops every prompt injection. List only teams you trust.
- **Permissions:** a Linear turn gets the toolsets your gateway gives Telegram. One case needs your hand: a toolset that comes from a
  plugin and that you turned off for Telegram stays on in Linear until you copy `known_plugin_toolsets.telegram` to
  `known_plugin_toolsets.linearchat` in `config.yaml`. A comment cannot run a gateway command or approve
  anything. When a step needs approval, the thread says so without showing the command, and the step does not run.
- **Scripts with your personal API key** comment as you, so they are answered. Give them a prefix and set `LINEAR_CHAT_IGNORE_PREFIX`.
  Comments made through a connector (MCP or another OAuth app) are recognised and skipped.

## When a comment is not answered

- Its author is not you, or it came through a connector.
- It was written before the plugin first ran, or more than one hour before it was read.
- It is empty, not on an issue, or in a team that is not listed.
- It was answered already, also after a restart.

## Polling and the API quota

Linear recommends webhooks and allows 5,000 requests an hour per OAuth app. This plugin polls so that it needs no public address.

| Interval | Average wait before the agent starts | Requests per hour | Share of the quota |
|---|---|---|---|
| 5 s | about 2.5 s | 1,440 | 29% |
| **10 s** | about 5 s | 720 | 14% |
| 30 s | about 15 s | 240 | 5% |

When Linear asks for a pause (`Retry-After`), nothing is written until it is over, one hour at most. A pause asked on a read also stops the reads.

If you want mentions, delegation or the agent working on tickets with tools, and you can expose an HTTPS address, look at
[hermes-linear](https://github.com/masha256/hermes-linear).

## When something fails

- **Linear cannot be read:** the next read asks for the same period again, so nothing is lost inside the hour.
- **Linear refused the answer:** it is kept and posted when Linear accepts it, for one hour.
- **The answer may have arrived** (a timeout, a dropped connection): it is not sent again. You may miss an answer, never get it twice.
- **A second comment on the same issue** waits for the running answer, then gets its own.
- **The agent needs to ask you something:** it asks in its answer, and your next comment is the reply. The buttons of Hermes' `clarify`
  tool do not exist in Linear.
- **The gateway restarts in the middle of an answer:** the comment is read again.

No log line carries the text of a comment, a token or a secret, except that a notice of the gateway itself is written to the log
instead of Linear.

## Development

The tests need a Hermes checkout and no account. On Linux with Python 3.12:

```bash
git clone --depth 1 --branch v1.0.6 https://github.com/NousResearch/hermes-agent
pip install --require-hashes --only-binary=:all: --no-deps -r requirements-ci.txt
HERMES_AGENT_DIR=$PWD/hermes-agent python -m unittest discover -s tests
```

`chat.py` decides who is answered and talks to Linear, `adapter.py` connects it to the gateway, `linear_api.py` is the API client.
Standard library only.

## License

[MIT](LICENSE)
