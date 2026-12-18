# Broadcast groups and send lists: design

Status, 18 Dec 2026: proposed, nothing built. Statements about today's broker were read in the source unless marked.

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

### How a request is approved (open)

- **(a) A command on the broker's host, recommended:** `group approve <id>` or `group refuse <id>`, which work on the database file.
  No route on the network can approve, so no token can. The owner can answer in a chat with a session that may log in to the host,
  and that session runs the command, so it works from a phone.
- **(b) A page to tap,** served by the broker. Needs a sign-in of its own and a new way in to the broker.
- **(c) Any home machine's token may approve** through the normal client. The least to set up, but a session could then approve its
  own request, and only a rule would stop it.
- **(d) The command of (a), held by a confirmation prompt** (raised by the owner, 18 Dec 2026). The session that gets the notice
  runs the approve command at once; a hook on that machine stops it and asks the owner, who allows or denies it where they are.
  - The hook holds the approval, not the request: a cloud environment has no such hook, so its own request cannot be held there.
  - The lock is still that no network route approves. The hook is the way the question is put: it does not see a command inside a
    script sent on stdin, so a session that may log in to the host is trusted either way, as in (a).
  - The hook cannot look a number up, so the command names the content: `group approve 12 --expect "<list> <action> <entry>"`.
    The broker's host refuses it if request 12 says something else, so what the owner reads is what is approved.
  - A denied or lost prompt changes nothing: the request stays `waiting` in the database.

## Who a sender may send to

Chosen by the owner, 18 Dec 2026, in the cloud relay's repo (relayed): the broker holds, for each cloud environment, a list of the
mailboxes it may send to, and an environment can ask for another, approved in the same way as a group join. Not built; its
own approval here is separate from that of groups.

- **The limit is switched on for a machine** (`serve --limit-sends <machine>`, repeatable; a machine with no token ends the
  start). The lists belong to its sender addresses, for example `cloud/env-1`.
- **A sender on a limited machine with no list may send to nobody.** One token may send under any name of its machine, so
  "no list means no limit" would let a made-up name send anywhere.
- Senders on every other machine are unaffected.
- An entry is an exact address or a group. A wildcard recipient from a limited sender is refused.
- Outside the list: 403, nothing stored. It holds on every route that can carry a message: `/send`, `/replace` and `/timer`. A
  timer is checked again when it comes due, so one set before an entry was removed is not delivered.
- `/peers` with a limited token shows only its own machine's addresses and the recipients on its lists.
- An environment asks only for itself. At most 5 requests wait per sender, so it cannot flood the owner.

## One table of requests for both

A request is stored as: list name, action (`add` or `remove`), entry, who asked, the reason, state (`waiting`, `approved`,
`refused`) and times. A group is a list named `group/<name>`; a sender's recipients are a list named `send/<address>`. The
commands, the notice and the answer are the same for both. The reason is the asker's own words and is shown as such.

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
