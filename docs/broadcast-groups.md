# Broadcast groups and send lists: design

Status, 18 Dec 2026: built, unreleased: groups, send lists, requests and their approval at the host (D103 (d)). How to use them: docs/usage.md; how to run them: docs/operations.md. Statements about the broker before this were read in the source unless marked.

## What it is for

A wildcard (`machine-a/*`) matches names, so it cannot say "only mailboxes that can reach the home network", and it takes in
every mailbox added later. A group is an address such as `group/home` whose members are listed, so the sender chooses
the audience.

Settled by the owner, 18 Dec 2026, in the cloud relay's repo (relayed): one membership list is kept with the broker, with an
option for a session to ask to join or leave a group.

## Sending to a group

- `group/` is a reserved machine name. The broker refuses to start if `tokens.json` has a machine called `group`.
- Any sender may send to a group. An unknown group, or one with no members, is refused and nothing is stored.
- **Members are repo addresses (`machine-a/repo`) or patterns (`machine-a/*`), never session addresses.** A session address is new
  with every session, so a list of them is out of date at once. Every session of a repo reads its repo mailbox already.
- **The members are fixed when the message is sent.** The message row keeps a copy of the list, so someone who joins later
  does not receive old broadcasts, and someone who leaves keeps what was already sent.
- One row per message, as for a wildcard: each mailbox has its own cursor, and the ack, receipt, withdraw and drain rules for a
  wildcard apply unchanged. The delivered message names the group as its recipient.
- `*/*` does not reach a group, and a group does not reach another group.
- An older broker stores mail to `group/home` for nobody. The reply to a group send therefore says `"group": true`, and the client
  fails without it, as for `--key`.

## Who is in a group

The broker's database holds the list. Two ways to change it:

| Who | How | Takes effect |
|---|---|---|
| The owner | a command on the broker's host: `group add`, `group remove`, `group list` | at once |
| A session | `group request join` or `leave`, for its own repo mailbox, with a reason | only when approved |

A request is stored and changes nothing. It is bound to the token's own machine: a session cannot ask for another machine's
mailbox. The same request twice is one request. The broker then sends one message to an address the operator names
(`serve --requests-to <address>`), whose session puts it to the owner. The requester gets a message with the answer.

### How a request is approved (settled, 18 Dec 2026: D103 (d))

The owner chose **(d)**: a command on the broker's host that works on the database file, held by a
confirmation prompt outside this repo. The session that gets the notice runs
`group approve <id> --expect "<list> <action> <entry>"`; a hook on that machine stops it and asks the
owner, who allows or denies it where they are.

- No route on the network approves, so no token can. The hook is the way the question is put; it does not
  see a command inside a script sent on stdin, so a session that may log in to the host is trusted either way.
- `--expect` names the content, and the host command refuses (changing nothing, printing what the request
  says) if request `<id>` says something else, so what the owner reads is what is approved. The list, entry
  and asker are checked to plain characters when a request is stored, and the reason, which is free text,
  is never in the command.
- Approving makes the change and marks the request approved in one transaction; `group refuse` only marks it.
  A denied or lost prompt changes nothing: the request stays `waiting`.
- The answer to the asker is sent by the running broker, not the host command, which writes no message:
  the broker is the only writer of messages and the only process that can push to a live socket.
- The prompt can be missed (a script copied to the host and run there, a direct database write), so the
  running broker reports every entry that appears on a list to the `--requests-to` address (D109 (a),
  20 Dec 2026), with the request that asked for it or `added at the host, no request`. That shows an
  approval the owner never saw; it does not prevent one. Details: docs/operations.md.
- Not chosen, in a line each: (a) the same command with no prompt; (b) a page served by the broker, which needs a
  sign-in and a new way in; (c) any home machine's token approves, so a session could approve its own request.

## Who a sender may send to

Chosen by the owner, 18 Dec 2026, in the cloud relay's repo (relayed): the broker holds, for each cloud environment, a list of the
mailboxes it may send to, and an environment can ask for another, approved in the same way as a group join. Built; its
approval is the same command as for groups.

- **The limit is switched on for a machine** (`serve --limit-sends <machine>`, repeatable; a machine with no token ends the
  start). The lists belong to its sender addresses, for example `cloud/env-1`.
- **A sender on a limited machine with no list may send to nobody.** One token may send under any name of its machine, so
  "no list means no limit" would let a made-up name send anywhere.
- Senders on every other machine are unaffected.
- An entry is an exact address or a group. A wildcard recipient from a limited sender is refused.
- Outside the list: 403, nothing stored. It holds on every route that can carry a message: `/send`, `/replace` and `/timer`. A
  timer is checked again when it comes due, so one set before an entry was removed is not delivered.
- **It may answer whoever wrote to it** (owner's decision, 18 Dec 2026, in the cloud relay's repo). A `/send` to an exact mailbox
  outside the list is allowed when `reply_to` names a message from that mailbox that reached the sender, directly, by a
  wildcard or by a group. Not when it was withdrawn or is more than 7 days old, and at most 5 answers per message, counting
  withdrawn ones. A repeat with the same key is not a new answer. `/replace` and `/timer` have no such right.
- `/peers` with a limited token shows only its own machine's addresses and the recipients on its lists.
- `GET /list?addr=<sender>` answers one sender's list, for a token of that sender's machine only:
  `{"addr": ..., "limited": true, "entries": [...]}`. `limited` is false where the machine is not limited.
- An environment asks only for itself. At most 5 requests wait per sender, so it cannot flood the owner.

## One table of requests for both

A request is stored as: list name, action (`add` or `remove`), entry, who asked, the reason, state (`waiting`, `approved`,
`refused`) and times. A group is a list named `group/<name>`; a sender's recipients are a list named `send/<address>`. The
commands, the notice and the answer are the same for both. The reason is the asker's own words and is shown as such.

## Choices where this design was silent (build, 18 Dec 2026)

- A replacement takes a fresh snapshot of the members; an empty group refuses it and the original stays.
- A held send to a group takes its members when it comes due. A held send the limit no longer allows, or
  to a group with no members left, is dropped and logged, not held.
- A limit on a machine also holds its token to its own machine's addresses and mail, in every mode.
  The list in force for a send is that of the `from` address; the limit applies by the token's machine or
  by the machine of `from`, so neither a limited token naming another machine's sender nor another
  machine's token naming a limited sender gets round it.
- A limited sender's reminder to itself is refused like any send not on its list.
- Duplicate means the same list, action, entry and asker. Five requests may wait per asker, fifteen per machine.
- A request for what is on the list already (or removal of what is not) is refused (409).
- Group requests are not signed even for a keyed address; `/register` text still shows in `peers`.

## Compatibility

New tables and one nullable column on `messages`, so an older broker still opens the database. After a rollback, stored group
mail reaches nobody until the newer broker returns: `group/home` matches no mailbox.

## Tests to write first

Unknown and empty group refused; a member receives, a non-member does not; a late joiner does not get old mail; a leaver keeps
what was sent; a wildcard does not reach a group; a request changes nothing; a request for another machine's mailbox is refused;
approve and refuse each notify the requester; no HTTP route approves.

For send lists: each of the three routes refuses a recipient outside the list and stores nothing; a limited machine's unlisted name
reaches nobody; a wildcard is refused; a timer whose entry was removed is not delivered; other machines are unaffected; `/peers`
shows a limited token only what it may reach.
