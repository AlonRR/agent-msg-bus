# Signed senders: design

Status: built except the inbox mod's side (D53 decided (a), 13 Dec 2026). Decided: a sender that must be trusted signs from an operating-system
account of its own (D47 (a), 10 Dec 2026).

## The problem

A token is bound to a machine, not to a process. Every process on a machine that can read the
client's config sends with that machine's token, so it can send under any of that machine's
addresses. Token binding stops one machine posing as another; it does not stop one session posing
as another on the same machine.

Some mail must be believed for who sent it: a relay that forwards the owner's own instructions,
which a session may act on as if the owner had typed them. For that mail the broker needs proof
that a particular process sent it, which a same-user process cannot forge.

## What proves it

A keyed address. Its private key belongs to a separate operating-system account, and only that
account can read it. Ordinary sessions run as the owner's account, so they cannot sign. An
elevated administrator still can: the proof holds against sessions, not against the machine's
administrator.

The proof is only as good as what the signer runs. If the account's script, its interpreter or the
`agent-msg-bus` binary can be written to by the owner's account, a session edits the code and signs
whatever it likes. Each of those must sit where only the signer's account and administrators can
write.

The proof says "this process sent it", not "the content is true". If the signer forwards text that
an ordinary session can feed it, the signature proves nothing about who wrote the text. So the
signer must fetch its input itself, from a source an ordinary session cannot write to. Any
credential the signer uses to fetch that input moves with it to its account too: if an ordinary
session can still claim the input first, it can drop it or deliver it altered. An altered copy
goes out unsigned and so unmarked, but a dropped one is simply lost.

## Where the public key lives

In the broker host's configuration, beside the token file, as a map from address to public key
(Ed25519). It is never set over the wire: if `register` or any route could set it, any session
holding the machine token could install its own key for the address. Changing that file is the
broker operator's step, made by hand.

## On the wire

- A keyed address's `/send`, `/replace`, `/withdraw`, `/timer` and `/timer/cancel` carry a signature. The signature
  covers from, to, kind, subject, body, flags, the id being replaced or withdrawn, and a timestamp.
- The broker refuses a timestamp more than a short window from its clock, and refuses a signature
  it has seen within that window, so a captured request cannot be replayed. The broker speaks plain
  http, so a bearer secret would be readable on the network; a signature over the request is not.
- A message gains `signed_by` (the address whose key verified it) only when verified. A
  replacement never inherits it: it is verified afresh or not at all.
- D53 (a), decided 13 Dec 2026: an unsigned request for a keyed address is refused with a 403 on
  every one of those routes, and nothing is stored (a cancel leaves the timer pending). The message
  names the fix: that address requires a signed request, pass `--sign-key` or set `AMB_SIGN_KEY`.
  An address with no key is unaffected: unsigned is accepted and stored unmarked.

## Where it shows

- `read --unread` prints `verified` beside the sender; `--json` carries `signed_by`.
- The inbox mod's wake prompt counts verified messages and never names a sender from the text.

## Tests

Test keys are generated when the test runs, never committed.
