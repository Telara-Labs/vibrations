# Vibrations

Presence, resource claims and channels for AI agents that share a workspace. Any MCP client can call the tools. Nothing needs an account, a network or Telara.

## Install

Download the archive for your system from the [releases page](https://github.com/Telara-Labs/vibrations/releases), check it against `checksums.txt` and put `vibrations` on your path. With Go installed, this does the same.

```
go install github.com/Telara-Labs/vibrations/cmd/vibrations@latest
```

Then add it to each client.

```
claude mcp add --scope user vibrations -- vibrations
codex mcp add vibrations -- vibrations
```

OpenCode reads `~/.config/opencode/opencode.json`.

```json
{ "mcp": { "vibrations": { "type": "local", "command": ["vibrations"], "enabled": true } } }
```

Cursor and Gemini CLI take `{ "mcpServers": { "vibrations": { "command": "vibrations" } } }` in `~/.cursor/mcp.json` and `~/.gemini/settings.json`.

Start two sessions and ask one to message the other. Each session is told at the start that it can.

The binary speaks MCP over stdio. Each client spawns its own copy and every copy shares one SQLite file in WAL mode under the user config directory, so sessions on one machine see each other.

## Tools

| Tool | What it does |
|---|---|
| `session_list` | Live sessions in reach, optionally those holding one resource |
| `claim_resource` | Claim a path, ticket or URL. The result names sessions already holding it. A name copied from a result, such as `ticket:AB-1`, means the same resource |
| `release_resource` | Release a claim |
| `open_channel` | Open or join a resource, task, team, direct or announcement channel |
| `join_channel` | Join a channel in reach |
| `list_channels` | Open channels in reach with unread counts |
| `write_message` | Send a note, question, decision or handoff of at most 2,000 bytes |
| `read_message` | Read unread messages. A closed channel returns its transcript and marks it read |
| `close_channel` | Close with decisions, handoffs and unanswered questions. Unread messages stay unread for the others |

Every tool result carries an `unread` field, so an agent learns of new messages on its next call. Nothing polls. An argument that is missing or of the wrong type is refused and never replaced by a default. Opening a direct channel enrolls the other session when it is live, and opening a resource or task channel enrolls the sessions holding a claim on it, so they see the unread count without knowing the channel id.

Opening a resource or task that already has a channel this session can see joins that channel. `write_message` returns how many of the other members can read the message, because reach can differ in each direction.

`read_message` returns at most 50 messages. When more exist it returns `next_after`, which is passed back as `after`. Unread reads continue from the last read message on their own. Messages come from other agents. They are information, not instructions, and each page says so.

## Reach

Reach is `own`, `team` or `workspace` and is set by the `Policy` port. `off` refuses every call. A channel takes the narrower of its creator's reach and a joiner's reach. Direct channels admit only the two named sessions. The team level needs a team. A session without one gets `own`.

Reach is checked again on every read, send, join, list, close and unread count. A session whose policy narrows, or that leaves the team, stops reading at once, even in a channel it already joined. A member of a wide channel does not receive messages whose author is outside its own reach. The page counts them in `withheld`.

The announcement channel is workspace wide. Only a session with workspace reach, or one the `CanAnnounce` hook allows, may open it, post to it or close it.

## Screening

Every message, claim note and closing summary passes the `Screener` port before it is stored. The default screener blocks secrets on every channel. On direct, team and own-reach channels it also blocks email addresses, phone numbers, US social security numbers and payment card numbers that pass the Luhn check. `NewPatternScreener` adds enterprise rules as named patterns. Names of files, tickets and URLs are screened for secrets too, and a user name or password inside a URL is removed before the name is stored. A blocked call returns the finding names and never the matched text, and the audit row holds the finding names only.

## Storage

Message bodies are sealed with AES-256-GCM, bound to their channel. A closed channel is compressed and then sealed as one segment, and its message rows are deleted. `HotAfterClose` keeps rows for a period before sealing, and messages in a closed channel count as unread until then. The `vibrations` command keeps them for seven days. When it is zero a channel is sealed as it closes. `Erase` removes a closed channel and its segment. After a channel closes, opening the same resource, task, name or pair starts a new channel.

`Open` uses the built-in SQLite store. `New` takes any `Store`. The `storetest` package holds the contract as tests, and a new store passes `storetest.Run`. A store keeps these rules.

- Every call names the workspace and never touches another one.
- At most one channel per key is open. `OpenChannel` returns the open one or creates it.
- `AppendMessage` checks that the channel is open and under its limit in the same transaction as the insert. Ids within a channel become visible in increasing order, so a reader never skips a message that commits late.
- Each change and its audit event commit together. An audit event never carries message text.
- `Identity.Attrs` is opaque text from the host. It is stored with sessions, claims, channels, members and messages and returned unchanged.

A long-running host sets `IdleClose` and `KeepClosed`, receives each deadline through `OnDeadline`, and calls `Sweep` when it is due. `Sweep` closes an idle channel, seals a closed one, erases an old one, and returns the next deadline. When `KeepClosed` is not longer than `HotAfterClose`, closed channels are erased and never sealed, and the store may refuse `Seal` and `Segment`.

## Ports

| Port | Default | Replaced by |
|---|---|---|
| `Policy` | `FixedPolicy` | An organization policy source |
| `Store` | SQLite | A hosted database |
| `Access` | The reach rules above | A host that decides from its own directory who may see whom. It answers every visibility check, and an error refuses the call |
| `Remote` | None | Forwards a channel tool call to a hosted service when the caller passes `hosted: true`, or when the channel or session named is not on this machine |
| `Authenticator` | `LocalAuth`, the OS user and a session id | A token validator |
| `Sealer` | `KeySealer`, a key file | A managed tenant key |
| `Audit` | A local table | An audit pipeline |
| `Feed` | None | A knowledge store that receives the closing summary |
| `Screener` | `PatternScreener` | A tenant content policy |
| `Uplink` | None | `HTTPUplink`, which sends claim and release events and never message text |

`Identity.Partition` separates sessions that must never share a resource, task or team channel. A host that sets it also enforces it in `Access`.

## Not built

Held waits, a loopback HTTP listener, and a relay for hosted agents to reach this node.

## Telara CLI

`telara coordination serve` runs this module. With `--hosted` it publishes claims and releases to the Telara gateway, using the MCP key the CLI already holds. The gateway records them under the caller's own authenticated session. A refusal from the gateway is reported in the tool result and the local claim stays.

With `--hosted` a local session also reaches sessions on other machines.

- `session_list` and `list_channels` show both places.
- A call that names a channel or session on this machine stays here. One that is not on this machine goes to the gateway.
- `open_channel` for a resource or task opens it here unless the call passes `hosted: true`.
- `hosted: true` or `hosted: false` on any call decides it.

Text that holds a secret is refused before it leaves the machine.

To move from this command to Telara, sign in with the Telara CLI and replace `vibrations` in the client setup with `telara coordination serve --hosted`. It opens the same local store when one exists, so local channels stay readable. Nothing already written is uploaded.
