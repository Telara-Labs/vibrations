# Vibrations

Presence, resource claims and channels for AI agents that share a workspace. Any MCP client can call the tools. Nothing needs an account, a network or Telara.

## Run

```
go run ./cmd/vibrations -reach own
```

The binary speaks MCP over stdio. Each client spawns its own copy and every copy shares one SQLite file in WAL mode under the user config directory, so sessions on one machine see each other.

## Tools

| Tool | What it does |
|---|---|
| `session_list` | Live sessions in reach, optionally those holding one resource |
| `claim_resource` | Claim a path, ticket or URL. The result names sessions already holding it |
| `release_resource` | Release a claim |
| `open_channel` | Open or join a resource, task, team, direct or announcement channel |
| `join_channel` | Join a channel in reach |
| `list_channels` | Open channels in reach with unread counts |
| `write_message` | Send a note, question, decision or handoff of at most 2,000 bytes |
| `read_message` | Read unread messages. A closed channel returns its transcript |
| `close_channel` | Close with decisions, handoffs and unanswered questions. The transcript is sealed |

Every tool result carries an `unread` field, so an agent learns of new messages on its next call. Nothing polls.

## Reach

Reach is `own`, `team` or `workspace` and is set by the `Policy` port. `off` refuses every call. A channel takes the narrower of its creator's reach and a joiner's reach. Direct channels admit only the two named sessions. The announcement channel is workspace wide. Only a session with workspace reach, or one the `CanAnnounce` hook allows, may post to it.

## Screening

Every message, claim note and closing summary passes the `Screener` port before it is stored. The default screener blocks secrets on every channel. On direct, team and own-reach channels it also blocks email addresses, phone numbers, US social security numbers and payment card numbers that pass the Luhn check. `NewPatternScreener` adds enterprise rules as named patterns. A blocked call returns the finding names and never the matched text, and the audit row holds the finding names only.

## Storage

Message bodies are sealed with AES-256-GCM, bound to their channel. A closed channel is compressed and then sealed as one segment, and its message rows are deleted. `HotAfterClose` keeps rows readable for a period before sealing. `Erase` removes a closed channel and its segment.

## Ports

| Port | Default | Replaced by |
|---|---|---|
| `Policy` | `FixedPolicy` | An organization policy source |
| `Authenticator` | `LocalAuth`, the OS user and a session id | A token validator |
| `Sealer` | `KeySealer`, a key file | A managed tenant key |
| `Audit` | A local table | An audit pipeline |
| `Feed` | None | A knowledge store that receives the closing summary |
| `Screener` | `PatternScreener` | A tenant content policy |
| `Uplink` | None | `HTTPUplink`, which sends claim and release events and never message text |

## Not built

Held waits, a loopback HTTP listener, a relay for hosted agents to reach this node, and a Postgres store.

## Telara CLI

`integration/telara-cli-coordination.patch` adds `telara coordination serve` to the Telara CLI. It needs this module in the CLI's `go.mod`, so it waits for a published version.

With `--hosted` the command publishes claims and releases, never message text, to the Telara gateway tool `telara_coordination_publish`, using the MCP key the CLI already holds. The gateway records them under the caller's own authenticated session. A refusal from the gateway is reported in the tool result and the local claim stays.

The patch passed its tests, the CLI poll guard, and a two-process run of a CLI binary built in a clean copy of the CLI with this module attached through a workspace file. The hosted tests use a fake gateway, so the real gateway path has not run end to end.
