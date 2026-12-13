//! Messages a sender can still change while nobody has acked them: withdraw, replace, status, and
//! the delivery receipt. The store half; `editable_unacked.rs` drives the same through the broker.
//!
//! The one rule under all of it: a message is the sender's to change only until the recipient's
//! mailbox cursor reaches it. After that the recipient may already have acted on it, and quietly
//! rewriting what they acted on would be worse than refusing.

mod common;

use agent_msg_bus::store::{NewMessage, Refusal, Registration, State, Store, RECEIPT_FROM};

fn store() -> Store {
    Store::open(":memory:").unwrap()
}

fn reg(addr: &str) -> Registration {
    Registration {
        addr: addr.into(),
        session_id: format!("sess-{addr}"),
        machine: "machine-a".into(),
        repo: "repo".into(),
        cwd: "/x".into(),
        pid: 1,
        version: "9.9.9-test".into(),
    }
}

fn msg(from: &str, to: &str, subject: &str) -> NewMessage {
    NewMessage {
        from: from.into(),
        to: to.into(),
        kind: "request".into(),
        subject: subject.into(),
        body: "b".into(),
        reply_to: String::new(),
    }
}

/// A store with `machine-a/s` (the sender) and `machine-a/r` (the recipient) registered.
fn pair() -> Store {
    let s = store();
    s.register(&reg("machine-a/s")).unwrap();
    s.register(&reg("machine-a/r")).unwrap();
    s
}

// ---- withdraw ------------------------------------------------------------------

#[test]
fn a_withdrawn_message_leaves_pending_but_stays_in_history_marked() {
    let s = pair();
    let id = s.send(&msg("machine-a/s", "machine-a/r", "oops")).unwrap();
    assert_eq!(s.pending_for("machine-a/r").unwrap().len(), 1, "precondition");

    assert_eq!(s.withdraw(&id, "machine-a/s").unwrap(), Ok(true));

    assert!(s.pending_for("machine-a/r").unwrap().is_empty(), "still delivered after withdrawal");
    let log = s.history("machine-a/r", None, 20).unwrap();
    assert_eq!(log.len(), 1, "the row must be kept, never deleted");
    assert!(log[0].withdrawn_at.is_some(), "history does not mark it withdrawn: {:?}", log[0]);
    assert_eq!(log[0].subject, "oops");
}

#[test]
fn withdrawing_twice_is_the_same_as_once() {
    let s = pair();
    let id = s.send(&msg("machine-a/s", "machine-a/r", "x")).unwrap();
    assert_eq!(s.withdraw(&id, "machine-a/s").unwrap(), Ok(true));
    let first = s.by_id(&id).unwrap().unwrap().withdrawn_at;
    assert_eq!(s.withdraw(&id, "machine-a/s").unwrap(), Ok(false), "second call is a no-op");
    assert_eq!(s.by_id(&id).unwrap().unwrap().withdrawn_at, first, "the first time is kept");
}

#[test]
fn a_message_the_recipient_acked_cannot_be_withdrawn() {
    let s = pair();
    let id = s.send(&msg("machine-a/s", "machine-a/r", "x")).unwrap();
    s.ack("machine-a/r", &id).unwrap();
    assert_eq!(s.withdraw(&id, "machine-a/s").unwrap(), Err(Refusal::Acked));
    assert!(s.by_id(&id).unwrap().unwrap().withdrawn_at.is_none(), "refused but still marked");
}

/// An ack past the message, not an ack of it: cursors are cumulative.
#[test]
fn an_ack_of_a_later_message_also_closes_the_window() {
    let s = pair();
    let first = s.send(&msg("machine-a/s", "machine-a/r", "one")).unwrap();
    let second = s.send(&msg("machine-a/s", "machine-a/r", "two")).unwrap();
    s.ack("machine-a/r", &second).unwrap();
    assert_eq!(s.withdraw(&first, "machine-a/s").unwrap(), Err(Refusal::Acked));
}

#[test]
fn a_later_message_acked_does_not_close_an_earlier_unacked_one_of_another_mailbox() {
    let s = pair();
    s.register(&reg("machine-a/other")).unwrap();
    let id = s.send(&msg("machine-a/s", "machine-a/r", "x")).unwrap();
    let elsewhere = s.send(&msg("machine-a/s", "machine-a/other", "y")).unwrap();
    s.ack("machine-a/other", &elsewhere).unwrap();
    assert_eq!(s.withdraw(&id, "machine-a/s").unwrap(), Ok(true), "another mailbox's cursor counted");
}

/// The recipient migrated: the message was addressed to the old name, the cursor lives on the new.
#[test]
fn an_ack_under_a_migrated_name_closes_the_window_whichever_name_was_used() {
    for ack_as in ["machine-a/new", "machine-a/old"] {
        let s = store();
        s.register(&reg("machine-a/s")).unwrap();
        s.register(&reg("machine-a/old")).unwrap();
        let id = s.send(&msg("machine-a/s", "machine-a/old", "x")).unwrap();
        s.register(&reg("machine-a/new")).unwrap();
        s.migrate("machine-a/old", "machine-a/new").unwrap();
        assert_eq!(s.pending_for("machine-a/new").unwrap().len(), 1, "precondition ({ack_as})");

        s.ack(ack_as, &id).unwrap();

        assert_eq!(
            s.withdraw(&id, "machine-a/s").unwrap(),
            Err(Refusal::Acked),
            "withdrawn after an ack as {ack_as}"
        );
    }
}

#[test]
fn a_message_to_a_wildcard_is_acked_once_any_mailbox_it_reached_acks_it() {
    let s = pair();
    let id = s.send(&msg("machine-a/s", "machine-a/*", "all")).unwrap();
    s.ack("machine-a/r", &id).unwrap();
    assert_eq!(s.withdraw(&id, "machine-a/s").unwrap(), Err(Refusal::Acked));
}

#[test]
fn only_the_sender_can_withdraw() {
    let s = pair();
    let id = s.send(&msg("machine-a/s", "machine-a/r", "x")).unwrap();
    assert_eq!(s.withdraw(&id, "machine-a/r").unwrap(), Err(Refusal::NotSender), "the recipient");
    assert_eq!(s.withdraw(&id, "machine-a/zzz").unwrap(), Err(Refusal::NotSender), "a stranger");
    assert!(s.by_id(&id).unwrap().unwrap().withdrawn_at.is_none());
}

#[test]
fn an_id_nothing_holds_is_not_found_and_a_timer_id_is_refused_by_name() {
    let s = pair();
    assert_eq!(
        s.withdraw("20260101T000000000-000000001", "machine-a/s").unwrap(),
        Err(Refusal::NotFound)
    );
    assert_eq!(s.withdraw("t20260101T000000000-000000001", "machine-a/s").unwrap(), Err(Refusal::Timer));
    assert_eq!(s.withdraw("not an id", "machine-a/s").unwrap(), Err(Refusal::NotFound));
}

// ---- replace -------------------------------------------------------------------

#[test]
fn replacing_withdraws_the_old_and_leaves_exactly_one_unread() {
    let s = pair();
    let old = s.send(&msg("machine-a/s", "machine-a/r", "v1")).unwrap();
    let new = s.replace(&old, &msg("machine-a/s", "machine-a/r", "v2"), false).unwrap().unwrap();

    assert_ne!(new, old);
    assert!(new > old, "the new id must sort above the old, or a cursor could skip it");
    let pending = s.pending_for("machine-a/r").unwrap();
    assert_eq!(pending.len(), 1, "the recipient's unread count is wrong: {pending:?}");
    assert_eq!(pending[0].id, new);
    assert_eq!(pending[0].replaces.as_deref(), Some(old.as_str()));
    assert!(s.by_id(&old).unwrap().unwrap().withdrawn_at.is_some());
    // Both rows stay in the log.
    assert_eq!(s.history("machine-a/r", None, 20).unwrap().len(), 2);
}

#[test]
fn replacing_a_message_the_recipient_acked_is_refused_and_stores_nothing() {
    let s = pair();
    let old = s.send(&msg("machine-a/s", "machine-a/r", "v1")).unwrap();
    s.ack("machine-a/r", &old).unwrap();
    assert_eq!(
        s.replace(&old, &msg("machine-a/s", "machine-a/r", "v2"), false).unwrap(),
        Err(Refusal::Acked)
    );
    assert_eq!(s.history("machine-a/r", None, 20).unwrap().len(), 1, "a new row was stored anyway");
}

#[test]
fn a_replacement_must_go_to_the_same_recipient_and_come_from_the_same_sender() {
    let s = pair();
    s.register(&reg("machine-a/elsewhere")).unwrap();
    let old = s.send(&msg("machine-a/s", "machine-a/r", "v1")).unwrap();
    assert_eq!(
        s.replace(&old, &msg("machine-a/s", "machine-a/elsewhere", "v2"), false).unwrap(),
        Err(Refusal::OtherRecipient)
    );
    assert_eq!(
        s.replace(&old, &msg("machine-a/r", "machine-a/r", "v2"), false).unwrap(),
        Err(Refusal::NotSender)
    );
    assert!(s.by_id(&old).unwrap().unwrap().withdrawn_at.is_none(), "a refusal changed the old one");
    assert_eq!(s.history("machine-a/r", None, 20).unwrap().len(), 1);
}

#[test]
fn a_message_already_withdrawn_cannot_be_replaced() {
    let s = pair();
    let old = s.send(&msg("machine-a/s", "machine-a/r", "v1")).unwrap();
    let new = s.replace(&old, &msg("machine-a/s", "machine-a/r", "v2"), false).unwrap().unwrap();
    assert_eq!(
        s.replace(&old, &msg("machine-a/s", "machine-a/r", "v3"), false).unwrap(),
        Err(Refusal::Withdrawn),
        "a second replacement of the same message would fork it"
    );
    assert_eq!(s.pending_for("machine-a/r").unwrap()[0].id, new);
    assert_eq!(s.pending_for("machine-a/r").unwrap().len(), 1);
}

#[test]
fn a_chain_of_replacements_leaves_the_last_one_unread() {
    let s = pair();
    let a = s.send(&msg("machine-a/s", "machine-a/r", "v1")).unwrap();
    let b = s.replace(&a, &msg("machine-a/s", "machine-a/r", "v2"), false).unwrap().unwrap();
    let c = s.replace(&b, &msg("machine-a/s", "machine-a/r", "v3"), false).unwrap().unwrap();
    let pending = s.pending_for("machine-a/r").unwrap();
    assert_eq!(pending.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(), [c.as_str()]);
    assert_eq!(s.status(&a, "machine-a/s").unwrap(), Ok(State::Replaced { by: b.clone() }));
}

// ---- status --------------------------------------------------------------------

#[test]
fn status_is_unread_acked_withdrawn_or_replaced() {
    let s = pair();
    let unread = s.send(&msg("machine-a/s", "machine-a/r", "u")).unwrap();
    assert_eq!(s.status(&unread, "machine-a/s").unwrap(), Ok(State::Unread));

    let gone = s.send(&msg("machine-a/s", "machine-a/r", "g")).unwrap();
    s.withdraw(&gone, "machine-a/s").unwrap().unwrap();
    assert_eq!(s.status(&gone, "machine-a/s").unwrap(), Ok(State::Withdrawn));

    let old = s.send(&msg("machine-a/s", "machine-a/r", "o")).unwrap();
    let new = s.replace(&old, &msg("machine-a/s", "machine-a/r", "n"), false).unwrap().unwrap();
    assert_eq!(s.status(&old, "machine-a/s").unwrap(), Ok(State::Replaced { by: new.clone() }));

    s.ack("machine-a/r", &new).unwrap();
    assert_eq!(s.status(&unread, "machine-a/s").unwrap(), Ok(State::Acked));
    assert_eq!(s.status(&new, "machine-a/s").unwrap(), Ok(State::Acked));
    // A withdrawn message the cursor has since passed is still withdrawn, not acked.
    assert_eq!(s.status(&gone, "machine-a/s").unwrap(), Ok(State::Withdrawn));
}

#[test]
fn status_is_the_senders_to_ask_and_names_a_missing_id() {
    let s = pair();
    let id = s.send(&msg("machine-a/s", "machine-a/r", "x")).unwrap();
    assert_eq!(s.status(&id, "machine-a/r").unwrap(), Err(Refusal::NotSender));
    assert_eq!(s.status("20260101T000000000-000000001", "machine-a/s").unwrap(), Err(Refusal::NotFound));
    assert_eq!(s.status("t20260101T000000000-000000001", "machine-a/s").unwrap(), Err(Refusal::Timer));
}

// ---- receipt -------------------------------------------------------------------

fn receipts_for(s: &Store, addr: &str) -> Vec<agent_msg_bus::store::Message> {
    s.history(addr, None, 100).unwrap().into_iter().filter(|m| m.kind == "receipt").collect()
}

#[test]
fn an_ack_past_a_flagged_message_sends_its_sender_one_receipt() {
    let s = pair();
    let id = s.send_receipted(&msg("machine-a/s", "machine-a/r", "x")).unwrap();
    assert!(receipts_for(&s, "machine-a/s").is_empty(), "a receipt before any ack");

    let made = s.ack("machine-a/r", &id).unwrap();

    assert_eq!(made.len(), 1, "the ack should report the receipt it made, for live delivery");
    let got = receipts_for(&s, "machine-a/s");
    assert_eq!(got.len(), 1);
    let r = &got[0];
    assert_eq!(r.from, RECEIPT_FROM);
    assert_eq!(r.to, "machine-a/s");
    assert_eq!(r.kind, "receipt");
    assert!(r.subject.contains(&id), "the subject does not name the acked id: {}", r.subject);
    assert!(r.body.contains(&id) && r.body.contains("machine-a/r"), "body: {}", r.body);
    assert!(r.body.contains("acked"), "body has no ack time: {}", r.body);
    // It is mail like any other: unread for the sender until acked.
    assert_eq!(s.pending_for("machine-a/s").unwrap().len(), 1);
}

#[test]
fn acking_again_or_further_never_repeats_a_receipt() {
    let s = pair();
    let id = s.send_receipted(&msg("machine-a/s", "machine-a/r", "x")).unwrap();
    s.ack("machine-a/r", &id).unwrap();
    let later = s.send(&msg("machine-a/s", "machine-a/r", "y")).unwrap();
    assert!(s.ack("machine-a/r", &id).unwrap().is_empty(), "the same ack again");
    assert!(s.ack("machine-a/r", &later).unwrap().is_empty(), "a later ack past an unflagged one");
    assert_eq!(receipts_for(&s, "machine-a/s").len(), 1);
}

#[test]
fn one_ack_across_several_flagged_messages_sends_one_receipt_each() {
    let s = pair();
    let a = s.send_receipted(&msg("machine-a/s", "machine-a/r", "a")).unwrap();
    let _plain = s.send(&msg("machine-a/s", "machine-a/r", "plain")).unwrap();
    let b = s.send_receipted(&msg("machine-a/s", "machine-a/r", "b")).unwrap();
    let c = s.send_receipted(&msg("machine-a/s", "machine-a/r", "c")).unwrap();

    let made = s.ack("machine-a/r", &c).unwrap();

    assert_eq!(made.len(), 3);
    let got = receipts_for(&s, "machine-a/s");
    assert_eq!(got.len(), 3, "not one per flagged message: {got:?}");
    for id in [&a, &b, &c] {
        let n = got.iter().filter(|r| r.subject.contains(id.as_str())).count();
        assert_eq!(n, 1, "{id} got {n} receipts");
    }
}

#[test]
fn a_partial_ack_receipts_only_what_it_passed() {
    let s = pair();
    let a = s.send_receipted(&msg("machine-a/s", "machine-a/r", "a")).unwrap();
    let b = s.send_receipted(&msg("machine-a/s", "machine-a/r", "b")).unwrap();
    s.ack("machine-a/r", &a).unwrap();
    assert_eq!(receipts_for(&s, "machine-a/s").len(), 1);
    s.ack("machine-a/r", &b).unwrap();
    assert_eq!(receipts_for(&s, "machine-a/s").len(), 2);
}

#[test]
fn a_withdrawn_message_never_gets_a_receipt() {
    let s = pair();
    let a = s.send_receipted(&msg("machine-a/s", "machine-a/r", "a")).unwrap();
    let b = s.send_receipted(&msg("machine-a/s", "machine-a/r", "b")).unwrap();
    s.withdraw(&a, "machine-a/s").unwrap().unwrap();
    s.ack("machine-a/r", &b).unwrap();
    let got = receipts_for(&s, "machine-a/s");
    assert_eq!(got.len(), 1, "{got:?}");
    assert!(got[0].subject.contains(&b));
}

#[test]
fn a_replacement_carries_its_own_receipt_flag_and_the_old_one_gets_none() {
    let s = pair();
    let old = s.send_receipted(&msg("machine-a/s", "machine-a/r", "v1")).unwrap();
    let new = s.replace(&old, &msg("machine-a/s", "machine-a/r", "v2"), true).unwrap().unwrap();
    s.ack("machine-a/r", &new).unwrap();
    let got = receipts_for(&s, "machine-a/s");
    assert_eq!(got.len(), 1);
    assert!(got[0].subject.contains(&new) && !got[0].subject.contains(&old));
}

#[test]
fn an_ack_that_moves_nothing_makes_no_receipt() {
    let s = pair();
    let a = s.send(&msg("machine-a/s", "machine-a/r", "a")).unwrap();
    let flagged = s.send_receipted(&msg("machine-a/s", "machine-a/r", "b")).unwrap();
    s.ack("machine-a/r", &flagged).unwrap();
    // An older cursor never moves the cursor back, so it passes nothing.
    assert!(s.ack("machine-a/r", &a).unwrap().is_empty());
    assert_eq!(receipts_for(&s, "machine-a/s").len(), 1);
}

#[test]
fn a_receipt_is_not_itself_receipted() {
    let s = pair();
    let id = s.send_receipted(&msg("machine-a/s", "machine-a/r", "x")).unwrap();
    s.ack("machine-a/r", &id).unwrap();
    let r = receipts_for(&s, "machine-a/s").remove(0);
    assert!(s.ack("machine-a/s", &r.id).unwrap().is_empty());
    assert_eq!(receipts_for(&s, "machine-a/s").len(), 1);
}

// ---- an old database -----------------------------------------------------------

/// A database from before these columns existed: opened, upgraded in place, and still readable.
#[test]
fn a_database_from_before_the_columns_existed_is_upgraded_in_place() {
    let dir = common::scratch(&format!("amb-editable-old-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("old.db");
    let _ = std::fs::remove_file(&path);
    {
        let c = rusqlite::Connection::open(&path).unwrap();
        c.execute_batch(
            "CREATE TABLE messages(
               id TEXT PRIMARY KEY, ts TEXT NOT NULL, sender TEXT NOT NULL, recipient TEXT NOT NULL,
               kind TEXT NOT NULL, subject TEXT NOT NULL, body TEXT NOT NULL,
               reply_to TEXT NOT NULL DEFAULT '');
             CREATE TABLE cursors(addr TEXT PRIMARY KEY, up_to TEXT NOT NULL);
             INSERT INTO cursors VALUES ('machine-a/r', '20260101T000000000-000000000');
             INSERT INTO messages VALUES
               ('20260102T000000000-000000001', '2026-01-02T00:00:00.000Z', 'machine-a/s',
                'machine-a/r', 'request', 'from the old schema', 'b', '');",
        )
        .unwrap();
    }
    let s = Store::open(path.to_str().unwrap()).unwrap();
    s.register(&reg("machine-a/r")).unwrap();

    let pending = s.pending_for("machine-a/r").unwrap();
    assert_eq!(pending.len(), 1, "the old row is lost or hidden");
    assert!(pending[0].withdrawn_at.is_none() && pending[0].replaces.is_none());
    assert!(pending[0].signed_by.is_none(), "an old row reads as unsigned");
    // The new operations work on the old row.
    assert_eq!(s.withdraw(&pending[0].id, "machine-a/s").unwrap(), Ok(true));
    assert!(s.pending_for("machine-a/r").unwrap().is_empty());
    drop(s);
    // And opening it a second time, now already upgraded, is not an error.
    Store::open(path.to_str().unwrap()).unwrap();
}

/// One message, several mailboxes: whichever acks it first earns the sender its receipt, and the
/// others' acks make no second one.
#[test]
fn a_message_to_a_pattern_is_receipted_once_however_many_mailboxes_ack_it() {
    let s = pair();
    s.register(&reg("machine-a/r2")).unwrap();
    let id = s.send_receipted(&msg("machine-a/s", "machine-a/*", "all")).unwrap();
    assert_eq!(s.ack("machine-a/r", &id).unwrap().len(), 1);
    assert!(s.ack("machine-a/r2", &id).unwrap().is_empty(), "a second mailbox's ack made a second receipt");
    assert_eq!(receipts_for(&s, "machine-a/s").len(), 1);
}

/// A migration hands the merged mailbox the OLDER cursor, so mail already acked is pending again
/// and acking it passes it a second time. Nothing may be receipted twice for that.
#[test]
fn acking_mail_again_after_a_migration_makes_no_second_receipt() {
    let s = store();
    for a in ["machine-a/s", "machine-a/old"] {
        s.register(&reg(a)).unwrap();
    }
    let id = s.send_receipted(&msg("machine-a/s", "machine-a/old", "x")).unwrap();
    s.ack("machine-a/old", &id).unwrap();
    s.register(&reg("machine-a/new")).unwrap();
    s.migrate("machine-a/old", "machine-a/new").unwrap();
    s.ack("machine-a/new", &id).unwrap();
    assert_eq!(receipts_for(&s, "machine-a/s").len(), 1);
}
