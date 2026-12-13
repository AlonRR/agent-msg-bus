//! Draining a gone session's mail into its repo mailbox: the store's half
//! (docs/session-mailboxes.md, increment 2).
//!
//! The drain is not `migrate`: `migrate` adopts the older of two cursors, so draining with it would
//! move the repo cursor back and replay the repo mailbox's whole acked history. These pin what the
//! drain does instead, one transaction at a time.

use agent_msg_bus::store::{
    is_session_address_of, NewMessage, Refusal, Registration, State, Store, DRAIN_FROM, DRAIN_KIND,
};
use time::{Duration, OffsetDateTime};

const REPO: &str = "machine-a/repo";
const S1: &str = "machine-a/repo.aaaaaaaa";
const S2: &str = "machine-a/repo.bbbbbbbb";
const SENDER: &str = "machine-a/sender";

fn reg(addr: &str) -> Registration {
    Registration {
        addr: addr.into(),
        session_id: format!("sess-{addr}"),
        machine: "machine-a".into(),
        repo: "repo".into(),
        cwd: "/x".into(),
        pid: 1,
        version: "t".into(),
    }
}

fn msg(from: &str, to: &str, subject: &str) -> NewMessage {
    NewMessage {
        from: from.into(),
        to: to.into(),
        kind: "fyi".into(),
        subject: subject.into(),
        body: format!("body of {subject}"),
        reply_to: String::new(),
    }
}

/// A store with the repo, two sessions and a sender registered, S1 and S2 subscribed as members of
/// REPO (so they may drain), then both disconnected `ago` ago.
fn world(ago: Duration) -> (Store, OffsetDateTime) {
    let s = Store::open(":memory:").unwrap();
    for a in [REPO, S1, S2, SENDER] {
        s.register(&reg(a)).unwrap();
    }
    let now = OffsetDateTime::now_utc();
    for a in [S1, S2] {
        s.note_subscription(a, Some(REPO)).unwrap();
        s.note_disconnect(a, now - ago).unwrap();
    }
    (s, now)
}

fn ids(v: &[agent_msg_bus::store::Message]) -> Vec<String> {
    v.iter().map(|m| m.id.clone()).collect()
}

// ---- which addresses drain -------------------------------------------------------------------

#[test]
fn only_an_id8_session_address_of_the_repo_is_a_session_address() {
    assert!(is_session_address_of(S1, REPO));
    assert!(!is_session_address_of(REPO, REPO), "the repo address itself");
    assert!(!is_session_address_of("machine-a/repo.orchestrator", REPO), "a pinned role name");
    assert!(!is_session_address_of("machine-a/repo.AAAAAAAA", REPO), "id8 is lower-case hex");
    assert!(!is_session_address_of("machine-a/repo.aaaaaaaaa", REPO), "nine characters");
    assert!(!is_session_address_of("machine-a/other.aaaaaaaa", REPO), "another repo's session");
}

#[test]
fn a_session_address_that_subscribed_as_a_member_is_drainable_and_a_pinned_or_repo_one_is_not() {
    let s = Store::open(":memory:").unwrap();
    s.note_subscription(S1, Some(REPO)).unwrap();
    s.note_subscription("machine-a/repo.orchestrator", Some(REPO)).unwrap();
    s.note_subscription(REPO, Some(REPO)).unwrap();
    s.note_subscription("machine-a/loner", None).unwrap();
    assert!(s.is_drainable(S1).unwrap());
    assert!(!s.is_drainable("machine-a/repo.orchestrator").unwrap(), "a pin never drains (D70)");
    assert!(!s.is_drainable(REPO).unwrap(), "the repo address never drains");
    assert!(!s.is_drainable("machine-a/loner").unwrap(), "no member_of, no drain");
}

#[test]
fn subscribing_again_without_member_of_makes_an_address_undrainable() {
    let s = Store::open(":memory:").unwrap();
    s.note_subscription(S1, Some(REPO)).unwrap();
    s.note_subscription(S1, None).unwrap();
    assert!(!s.is_drainable(S1).unwrap());
}

#[test]
fn a_pinned_address_with_unread_mail_is_never_drained() {
    let s = Store::open(":memory:").unwrap();
    let pin = "machine-a/repo.orchestrator";
    for a in [REPO, pin, SENDER] {
        s.register(&reg(a)).unwrap();
    }
    s.note_subscription(pin, Some(REPO)).unwrap();
    s.note_disconnect(pin, OffsetDateTime::now_utc() - Duration::hours(5)).unwrap();
    s.send(&msg(SENDER, pin, "for the pin")).unwrap();
    assert!(s.drain_due("9999-01-01T00:00:00.000Z").unwrap().is_empty());
    assert!(s.drain_session(pin, OffsetDateTime::now_utc()).unwrap().is_empty());
    assert_eq!(s.pending_for(pin).unwrap().len(), 1, "its mail stays its own");
    assert_eq!(s.mailbox_of(pin).unwrap(), pin, "no alias was written");
}

// ---- the clock -------------------------------------------------------------------------------

#[test]
fn the_clock_starts_at_the_disconnect_and_stops_at_a_reconnect() {
    let s = Store::open(":memory:").unwrap();
    s.note_subscription(S1, Some(REPO)).unwrap();
    assert_eq!(s.disconnected_at(S1).unwrap(), None, "connected: no clock");
    let gone = OffsetDateTime::now_utc() - Duration::minutes(10);
    s.note_disconnect(S1, gone).unwrap();
    assert_eq!(s.disconnected_at(S1).unwrap(), Some(agent_msg_bus::store::ts_of(gone)));
    s.note_subscription(S1, Some(REPO)).unwrap(); // it came back
    assert_eq!(s.disconnected_at(S1).unwrap(), None, "a reconnect stops the clock");
}

#[test]
fn an_address_is_due_only_once_its_grace_has_passed() {
    let (s, now) = world(Duration::minutes(10));
    let cutoff = |grace: Duration| agent_msg_bus::store::ts_of(now - grace);
    assert!(s.drain_due(&cutoff(Duration::minutes(30))).unwrap().is_empty(), "10 min is inside 30");
    let mut due = s.drain_due(&cutoff(Duration::minutes(5))).unwrap();
    due.sort();
    assert_eq!(due, vec![S1.to_string(), S2.to_string()]);
}

#[test]
fn the_clock_survives_a_broker_restart() {
    let dir = std::env::temp_dir().join(format!("amb-drain-restart-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("bus.db");
    let gone = OffsetDateTime::now_utc() - Duration::minutes(45);
    {
        let s = Store::open(db.to_str().unwrap()).unwrap();
        s.register(&reg(S1)).unwrap();
        s.note_subscription(S1, Some(REPO)).unwrap();
        s.note_disconnect(S1, gone).unwrap();
    }
    let s = Store::open(db.to_str().unwrap()).unwrap();
    assert_eq!(s.disconnected_at(S1).unwrap(), Some(agent_msg_bus::store::ts_of(gone)));
    let cutoff = agent_msg_bus::store::ts_of(OffsetDateTime::now_utc() - Duration::minutes(30));
    assert_eq!(s.drain_due(&cutoff).unwrap(), vec![S1.to_string()], "45 min gone is past a 30 min grace");
}

#[test]
fn an_address_with_no_stamp_and_no_socket_gets_one_now_and_an_existing_stamp_is_kept() {
    // A socket that was live when the broker died never released, so its row has no stamp. The
    // clock starts when the broker next looks, never earlier and never reset by looking again.
    let s = Store::open(":memory:").unwrap();
    s.note_subscription(S1, Some(REPO)).unwrap();
    s.note_subscription(S2, Some(REPO)).unwrap();
    let earlier = OffsetDateTime::now_utc() - Duration::minutes(20);
    s.note_disconnect(S2, earlier).unwrap();
    let now = OffsetDateTime::now_utc();
    assert_eq!(s.stamp_unstamped(now, &|_| false).unwrap(), 1);
    assert_eq!(s.disconnected_at(S1).unwrap(), Some(agent_msg_bus::store::ts_of(now)));
    assert_eq!(s.disconnected_at(S2).unwrap(), Some(agent_msg_bus::store::ts_of(earlier)), "kept");
    // A live address is not stamped.
    s.note_subscription(S1, Some(REPO)).unwrap();
    assert_eq!(s.stamp_unstamped(now, &|a| a == S1).unwrap(), 0);
    assert_eq!(s.disconnected_at(S1).unwrap(), None);
}

// ---- the drain -------------------------------------------------------------------------------

#[test]
fn a_drain_refiles_exactly_the_unread_mail_with_new_ids_after_the_repo_cursor() {
    let (s, now) = world(Duration::minutes(40));
    let read = s.send(&msg(SENDER, S1, "already read")).unwrap();
    let signed = s
        .send_signed(
            &NewMessage {
                from: SENDER.into(),
                to: S1.into(),
                kind: "request".into(),
                subject: "signed one".into(),
                body: "do it".into(),
                reply_to: "some-id".into(),
            },
            false,
            Some(SENDER),
        )
        .unwrap();
    let plain = s.send(&msg(SENDER, S1, "plain one")).unwrap();
    s.ack(S1, &read).unwrap();
    let repo_cursor = s.cursor_of(REPO).unwrap();

    let copies = s.drain_session(S1, now).unwrap();

    assert_eq!(copies.len(), 2, "only the two unread: {copies:?}");
    let (a, b) = (&copies[0], &copies[1]);
    assert_eq!((a.original_id.as_deref(), b.original_id.as_deref()), (Some(signed.as_str()), Some(plain.as_str())));
    for c in &copies {
        assert_eq!(c.to, REPO);
        assert_eq!(c.from, SENDER);
        assert_eq!(c.drained_from.as_deref(), Some(S1));
        assert!(c.id.as_str() > repo_cursor.as_str(), "a copy sorts after the repo cursor, so it is unread there");
        assert!(c.id.as_str() > plain.as_str(), "a new id, above everything stored");
        assert!(c.handled_by.is_none() && c.handled_at.is_none());
    }
    assert_eq!((a.kind.as_str(), a.subject.as_str(), a.body.as_str(), a.reply_to.as_str()), ("request", "signed one", "do it", "some-id"));
    assert_eq!(a.signed_by.as_deref(), Some(SENDER), "the signature the broker verified is kept");
    assert_eq!(b.signed_by, None);
    assert_eq!(ids(&s.pending_for(REPO).unwrap()), ids(&copies), "the repo mailbox now holds exactly the copies as unread");
}

#[test]
fn the_repo_cursor_never_moves_back() {
    // The regression test for `migrate`: the session cursor is behind the repo cursor, as it is
    // whenever the repo's mail was acked after the session started.
    let (s, now) = world(Duration::minutes(40));
    let old1 = s.send(&msg(SENDER, REPO, "old repo mail 1")).unwrap();
    let old2 = s.send(&msg(SENDER, REPO, "old repo mail 2")).unwrap();
    s.ack(REPO, &old2).unwrap();
    let repo_cursor = s.cursor_of(REPO).unwrap();
    assert!(s.cursor_of(S1).unwrap() < repo_cursor, "setup: the session cursor is behind the repo's");
    s.send(&msg(SENDER, S1, "for the session")).unwrap();

    s.drain_session(S1, now).unwrap();

    assert_eq!(s.cursor_of(REPO).unwrap(), repo_cursor, "the repo cursor did not move");
    let pending = s.pending_for(REPO).unwrap();
    assert_eq!(pending.len(), 1, "the acked repo history was not replayed: {pending:?}");
    assert_eq!(pending[0].subject, "for the session");
    assert!(!ids(&pending).contains(&old1));
}

#[test]
fn the_session_cursor_moves_past_what_was_drained_and_the_name_becomes_an_alias_of_the_repo() {
    let (s, now) = world(Duration::minutes(40));
    let last = s.send(&msg(SENDER, S1, "one")).unwrap();
    s.drain_session(S1, now).unwrap();
    assert!(s.cursor_of(S1).unwrap() >= last);
    assert_eq!(s.mailbox_of(S1).unwrap(), REPO);
    assert!(s.is_drained(S1).unwrap());
    assert!(s.pending_for(S1).unwrap().iter().all(|m| m.drained_from.is_some()), "pending through the alias is the repo's");
    assert!(s.drain_due("9999-01-01T00:00:00.000Z").unwrap().contains(&S2.to_string()));
    assert!(!s.drain_due("9999-01-01T00:00:00.000Z").unwrap().contains(&S1.to_string()), "drained once, not every tick");
}

#[test]
fn mail_sent_to_a_drained_address_lands_in_the_repo_mailbox() {
    let (s, now) = world(Duration::minutes(40));
    s.drain_session(S1, now).unwrap();
    let id = s.send(&msg(SENDER, S1, "to the dead name")).unwrap();
    let pending = s.pending_for(REPO).unwrap();
    assert_eq!(ids(&pending), vec![id], "resolved through the alias from the moment it was stored");
}

#[test]
fn a_session_with_nothing_unread_is_still_aliased_so_later_mail_is_not_stranded() {
    let (s, now) = world(Duration::minutes(40));
    assert!(s.drain_session(S1, now).unwrap().is_empty());
    assert_eq!(s.mailbox_of(S1).unwrap(), REPO);
}

#[test]
fn mail_to_a_pattern_the_repo_already_receives_is_not_copied() {
    // `machine-a/*` reaches the repo mailbox by itself. Re-filing it would hand the repo two copies.
    let (s, now) = world(Duration::minutes(40));
    let broadcast = s.send(&msg(SENDER, "machine-a/*", "to everyone")).unwrap();
    s.send(&msg(SENDER, S1, "to me")).unwrap();
    assert!(s.pending_for(S1).unwrap().iter().any(|m| m.id == broadcast));

    let copies = s.drain_session(S1, now).unwrap();

    assert_eq!(copies.len(), 1);
    assert_eq!(copies[0].subject, "to me");
    let in_repo: Vec<_> = s.pending_for(REPO).unwrap().into_iter().map(|m| m.subject).collect();
    assert_eq!(in_repo.iter().filter(|x| x.as_str() == "to everyone").count(), 1, "once: {in_repo:?}");
}

#[test]
fn a_withdrawn_message_is_not_drained() {
    let (s, now) = world(Duration::minutes(40));
    let id = s.send(&msg(SENDER, S1, "taken back")).unwrap();
    assert_eq!(s.withdraw(&id, SENDER).unwrap(), Ok(true));
    assert!(s.drain_session(S1, now).unwrap().is_empty());
}

// ---- who handled a copy ----------------------------------------------------------------------

#[test]
fn an_ack_with_by_that_passes_a_drained_copy_records_who_and_when_and_one_without_records_nothing() {
    let (s, now) = world(Duration::minutes(40));
    s.send(&msg(SENDER, S1, "one")).unwrap();
    s.send(&msg(SENDER, S1, "two")).unwrap();
    let copies = s.drain_session(S1, now).unwrap();

    // An ack that names nobody sets neither field.
    s.ack_by(REPO, &copies[0].id, None).unwrap();
    assert_eq!(s.by_id(&copies[0].id).unwrap().unwrap().handled_by, None);

    // The same mailbox, a later ack, naming the session: only what it newly passes is marked.
    s.ack_by(REPO, &copies[1].id, Some(S2)).unwrap();
    let first = s.by_id(&copies[0].id).unwrap().unwrap();
    let second = s.by_id(&copies[1].id).unwrap().unwrap();
    assert_eq!(first.handled_by, None, "passed by an earlier ack that named nobody: nothing recorded after the fact");
    assert_eq!(second.handled_by.as_deref(), Some(S2));
    assert!(second.handled_at.is_some());
}

#[test]
fn an_ack_with_by_leaves_ordinary_messages_alone() {
    let (s, _) = world(Duration::minutes(40));
    let id = s.send(&msg(SENDER, REPO, "ordinary")).unwrap();
    s.ack_by(REPO, &id, Some(S1)).unwrap();
    let m = s.by_id(&id).unwrap().unwrap();
    assert_eq!((m.handled_by, m.handled_at, m.drained_from), (None, None, None));
}

// ---- the sender's view of a drained original -------------------------------------------------

#[test]
fn withdraw_on_an_original_id_follows_it_to_the_copy() {
    let (s, now) = world(Duration::minutes(40));
    let id = s.send(&msg(SENDER, S1, "changed my mind")).unwrap();
    let copy = s.drain_session(S1, now).unwrap().remove(0);

    assert_eq!(s.withdraw(&id, SENDER).unwrap(), Ok(true), "the original looks acked (the session cursor moved) but the copy is not");

    assert!(s.pending_for(REPO).unwrap().is_empty(), "the copy is withdrawn from the repo mailbox");
    assert!(s.by_id(&copy.id).unwrap().unwrap().withdrawn_at.is_some());
    assert_eq!(s.withdraw(&id, SENDER).unwrap(), Ok(false), "asking again is the same as once");
}

#[test]
fn withdraw_on_an_original_id_is_refused_once_the_repo_acked_the_copy() {
    let (s, now) = world(Duration::minutes(40));
    let id = s.send(&msg(SENDER, S1, "too late")).unwrap();
    let copy = s.drain_session(S1, now).unwrap().remove(0);
    s.ack(REPO, &copy.id).unwrap();
    assert_eq!(s.withdraw(&id, SENDER).unwrap(), Err(Refusal::Acked));
}

#[test]
fn status_on_an_original_id_reports_the_copys_state() {
    let (s, now) = world(Duration::minutes(40));
    let id = s.send(&msg(SENDER, S1, "where is it")).unwrap();
    let copy = s.drain_session(S1, now).unwrap().remove(0);
    assert_eq!(s.status(&id, SENDER).unwrap(), Ok(State::Unread), "not Acked, though the session cursor passed it");
    s.ack(REPO, &copy.id).unwrap();
    assert_eq!(s.status(&id, SENDER).unwrap(), Ok(State::Acked));
}

#[test]
fn replace_on_an_original_id_withdraws_the_copy_and_sends_the_new_message() {
    let (s, now) = world(Duration::minutes(40));
    let id = s.send(&msg(SENDER, S1, "v1")).unwrap();
    s.drain_session(S1, now).unwrap();

    let new_id = s.replace(&id, &msg(SENDER, S1, "v2"), false).unwrap().expect("refused");

    let subjects: Vec<_> = s.pending_for(REPO).unwrap().into_iter().map(|m| m.subject).collect();
    assert_eq!(subjects, vec!["v2".to_string()], "the copy of v1 is gone, v2 reached the repo through the alias");
    assert_eq!(s.status(&id, SENDER).unwrap(), Ok(State::Replaced { by: new_id }));
}

// ---- taking the name back and telling the session ---------------------------------------------

#[test]
fn a_returning_session_takes_its_name_back_and_the_copies_stay_in_the_repo_mailbox() {
    let (s, now) = world(Duration::minutes(40));
    s.send(&msg(SENDER, S1, "waiting")).unwrap();
    let copies = s.drain_session(S1, now).unwrap();

    s.take_back(S1, now).unwrap();

    assert_eq!(s.mailbox_of(S1).unwrap(), S1, "the alias is gone");
    assert!(!s.is_drained(S1).unwrap());
    assert_eq!(ids(&s.pending_for(REPO).unwrap()), ids(&copies), "D67 (a): the copies stay where they are");
    assert!(s.pending_for(S1).unwrap().iter().all(|m| m.kind == DRAIN_KIND), "only the notice is the session's own");
}

#[test]
fn a_session_that_was_never_drained_is_sent_no_notice() {
    let (s, now) = world(Duration::minutes(1));
    assert_eq!(s.take_back(S1, now).unwrap(), None);
    assert!(s.pending_for(S1).unwrap().is_empty());
}

#[test]
fn a_session_drained_with_nothing_unread_is_sent_no_notice_either() {
    let (s, now) = world(Duration::minutes(40));
    s.drain_session(S1, now).unwrap();
    assert_eq!(s.take_back(S1, now).unwrap(), None);
    assert_eq!(s.mailbox_of(S1).unwrap(), S1, "it still took its name back");
    assert!(s.pending_for(S1).unwrap().is_empty());
}

#[test]
fn the_notice_lists_each_copy_as_unread_or_handled_and_carries_no_bodies() {
    let (s, now) = world(Duration::minutes(40));
    let o1 = s.send(&msg(SENDER, S1, "first")).unwrap();
    let o2 = s.send(&msg(SENDER, S1, "second\nwith a newline")).unwrap();
    let copies = s.drain_session(S1, now).unwrap();
    s.ack_by(REPO, &copies[0].id, Some(S2)).unwrap();
    let handled_at = s.by_id(&copies[0].id).unwrap().unwrap().handled_at.unwrap();

    let notice = s.take_back(S1, now).unwrap().expect("a notice");

    assert_eq!((notice.from.as_str(), notice.to.as_str(), notice.kind.as_str()), (DRAIN_FROM, S1, DRAIN_KIND));
    assert_eq!(notice.subject, format!("drained: 2 message(s) moved to {REPO}"));
    let lines: Vec<&str> = notice.body.lines().collect();
    assert_eq!(lines.len(), 3, "a header and one line per copy: {:?}", notice.body);
    assert!(lines[0].starts_with(&format!("drained 2 message(s) from {S1} to {REPO} at ")), "{}", lines[0]);
    assert_eq!(
        lines[1],
        format!("{o1} -> {} | from {SENDER} | kind fyi | subject: first | handled by {S2} at {handled_at}", copies[0].id)
    );
    assert_eq!(
        lines[2],
        format!("{o2} -> {} | from {SENDER} | kind fyi | subject: second with a newline | unread", copies[1].id)
    );
    assert!(!notice.body.contains("body of"), "no message bodies");
    // It is an ordinary stored message: unread for the session until it acks.
    assert_eq!(ids(&s.pending_for(S1).unwrap()), vec![notice.id]);
}

#[test]
fn a_copy_acked_without_a_name_is_listed_as_acked_with_no_handler_on_record() {
    let (s, now) = world(Duration::minutes(40));
    s.send(&msg(SENDER, S1, "quiet ack")).unwrap();
    let copies = s.drain_session(S1, now).unwrap();
    s.ack(REPO, &copies[0].id).unwrap();
    let notice = s.take_back(S1, now).unwrap().unwrap();
    assert!(notice.body.lines().nth(1).unwrap().ends_with("| acked, handler not recorded"), "{}", notice.body);
}

#[test]
fn a_second_drain_is_told_only_about_its_own_copies() {
    let (s, now) = world(Duration::minutes(40));
    s.send(&msg(SENDER, S1, "first round")).unwrap();
    s.drain_session(S1, now).unwrap();
    let first_notice = s.take_back(S1, now).unwrap().unwrap();
    s.ack(S1, &first_notice.id).unwrap(); // an unread notice would drain with the rest

    // It goes away again, with more mail.
    s.note_subscription(S1, Some(REPO)).unwrap();
    s.note_disconnect(S1, now - Duration::minutes(40)).unwrap();
    s.send(&msg(SENDER, S1, "second round")).unwrap();
    s.drain_session(S1, now).unwrap();
    let notice = s.take_back(S1, now).unwrap().unwrap();

    assert_eq!(notice.subject, format!("drained: 1 message(s) moved to {REPO}"));
    assert!(notice.body.contains("second round") && !notice.body.contains("first round"), "{}", notice.body);
}

#[test]
fn mail_sent_to_the_dead_name_while_drained_stays_in_the_repo_mailbox_after_take_back() {
    // D67 (a): drained mail stays in the repo mailbox. Mail that arrives for the dead name while it
    // is drained belongs to the repo from the moment it is stored, and take-back does not pull it
    // back to the session (this test pinned the opposite, that it became the session's own again).
    let (s, now) = world(Duration::minutes(40));
    s.drain_session(S1, now).unwrap();
    let id = s.send(&msg(SENDER, S1, "while you were gone")).unwrap();
    assert_eq!(ids(&s.pending_for(REPO).unwrap()), vec![id.clone()]);

    let notice = s.take_back(S1, now).unwrap().expect("a notice for mail that arrived while drained");

    let in_repo = s.pending_for(REPO).unwrap();
    assert_eq!(in_repo.len(), 1, "still unread in the repo mailbox: {in_repo:?}");
    assert_eq!(in_repo[0].original_id.as_deref(), Some(id.as_str()));
    assert_eq!(in_repo[0].drained_from.as_deref(), Some(S1));
    assert_eq!(ids(&s.pending_for(S1).unwrap()), vec![notice.id.clone()], "the session sees only the notice");
    assert!(notice.body.lines().nth(1).unwrap().starts_with(&format!("{id} -> {} |", in_repo[0].id)), "{}", notice.body);
    assert!(notice.body.lines().nth(1).unwrap().ends_with("| unread"), "{}", notice.body);
}

#[test]
fn mail_that_arrived_while_drained_and_was_handled_is_in_the_notice_as_handled_and_not_resurrected() {
    let (s, now) = world(Duration::minutes(40));
    s.drain_session(S1, now).unwrap();
    let id = s.send(&msg(SENDER, S1, "handled while away")).unwrap();
    s.ack_by(REPO, &id, Some(S2)).unwrap();
    let at = s.by_id(&id).unwrap().unwrap().handled_at.expect("the ack named S2, so it is recorded");

    let notice = s.take_back(S1, now).unwrap().expect("a notice");

    assert!(notice.body.lines().nth(1).unwrap().ends_with(&format!("| handled by {S2} at {at}")), "{}", notice.body);
    assert!(s.pending_for(REPO).unwrap().is_empty(), "nothing is unread in the repo");
    assert_eq!(ids(&s.pending_for(S1).unwrap()), vec![notice.id], "and it does not come back to the session");
}

#[test]
fn a_copy_whose_sender_is_the_repo_address_is_unread_in_the_repo_mailbox() {
    let (s, now) = world(Duration::minutes(40));
    s.send(&msg(REPO, S1, "from the repo address")).unwrap();
    let copies = s.drain_session(S1, now).unwrap();
    assert_eq!(copies.len(), 1);
    assert_eq!(ids(&s.pending_for(REPO).unwrap()), ids(&copies), "not hidden by the echo filter");
}

fn receipted(s: &Store, to: &str, subject: &str) -> String {
    s.send_receipted(&msg(SENDER, to, subject)).unwrap()
}

fn receipts_for(s: &Store) -> Vec<agent_msg_bus::store::Message> {
    s.history(SENDER, None, 50).unwrap().into_iter().filter(|m| m.kind == "receipt").collect()
}

#[test]
fn acking_a_drained_copy_sends_the_receipt_naming_the_original_id_once() {
    let (s, now) = world(Duration::minutes(40));
    let original = receipted(&s, S1, "please confirm");
    let copy = s.drain_session(S1, now).unwrap().remove(0);

    let made = s.ack_by(REPO, &copy.id, Some(S2)).unwrap();

    assert_eq!(made.len(), 1, "one receipt: {made:?}");
    assert_eq!(made[0].to, SENDER);
    assert!(made[0].subject.contains(&original) && !made[0].subject.contains(&copy.id), "{}", made[0].subject);
    assert!(made[0].body.starts_with(&format!("id: {original}\n")), "{}", made[0].body);
    s.ack_by(REPO, &copy.id, Some(S2)).unwrap();
    assert_eq!(receipts_for(&s).len(), 1, "an ack again makes no second receipt");
}

#[test]
fn an_original_older_than_the_repo_cursor_is_still_receipted_through_its_copy() {
    // The original sits below the repo cursor, so only the copy (a new id above it) can be passed
    // by a repo ack. The receipt must come from the copy, naming the id the sender holds.
    let (s, now) = world(Duration::minutes(40));
    let original = receipted(&s, S1, "old and receipted");
    let newer = s.send(&msg(SENDER, REPO, "later repo mail")).unwrap();
    s.ack(REPO, &newer).unwrap();
    assert!(newer.as_str() > original.as_str());
    let copy = s.drain_session(S1, now).unwrap().remove(0);

    let made = s.ack(REPO, &copy.id).unwrap();

    assert_eq!(made.len(), 1, "one receipt: {made:?}");
    assert!(made[0].body.starts_with(&format!("id: {original}\n")), "{}", made[0].body);
    assert_eq!(receipts_for(&s).len(), 1);
}

#[test]
fn a_receipt_already_sent_for_the_original_is_not_sent_again_for_its_copy() {
    // A file database, so the test can mark the original as already receipted from outside.
    let dir = std::env::temp_dir().join(format!("amb-drain-receipt-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("bus.db");
    let s = Store::open(db.to_str().unwrap()).unwrap();
    for a in [REPO, S1, SENDER] {
        s.register(&reg(a)).unwrap();
    }
    let now = OffsetDateTime::now_utc();
    s.note_subscription(S1, Some(REPO)).unwrap();
    s.note_disconnect(S1, now - Duration::minutes(40)).unwrap();
    let original = receipted(&s, S1, "receipted already");
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute("UPDATE messages SET receipted_at = '2026-01-01T00:00:00.000Z' WHERE id = ?1", [&original])
        .unwrap();
    let copy = s.drain_session(S1, now).unwrap().remove(0);
    assert!(s.ack(REPO, &copy.id).unwrap().is_empty());
    assert!(receipts_for(&s).is_empty());
}

#[test]
fn mail_that_arrived_while_drained_and_asked_for_a_receipt_is_receipted_once_with_its_own_id() {
    let (s, now) = world(Duration::minutes(40));
    s.drain_session(S1, now).unwrap();
    let id = receipted(&s, S1, "to the dead name");
    let made = s.ack(REPO, &id).unwrap();
    assert_eq!(made.len(), 1);
    assert!(made[0].subject.contains(&id));
}

#[test]
fn read_drained_lists_every_copy_acked_or_not_with_who_handled_it() {
    let (s, now) = world(Duration::minutes(40));
    s.send(&msg(SENDER, S1, "one")).unwrap();
    s.send(&msg(SENDER, S1, "two")).unwrap();
    s.send(&msg(SENDER, S2, "someone else's")).unwrap();
    let copies = s.drain_session(S1, now).unwrap();
    s.drain_session(S2, now).unwrap();
    s.ack_by(REPO, &copies[0].id, Some(S2)).unwrap();

    let listed = s.drained_copies(S1, 20).unwrap();

    assert_eq!(listed.iter().map(|m| m.subject.as_str()).collect::<Vec<_>>(), vec!["one", "two"]);
    assert_eq!(listed[0].handled_by.as_deref(), Some(S2));
    assert_eq!(listed[1].handled_by, None);
    assert_eq!(s.drained_copies(S1, 1).unwrap().len(), 1, "the limit applies, newest kept");
}

#[test]
fn the_new_fields_are_absent_from_the_json_of_an_ordinary_message() {
    let (s, _) = world(Duration::minutes(40));
    let id = s.send(&msg(SENDER, REPO, "plain")).unwrap();
    let v = serde_json::to_value(s.by_id(&id).unwrap().unwrap()).unwrap();
    for f in ["drained_from", "original_id", "handled_by", "handled_at"] {
        assert!(v.get(f).is_none(), "{f} appeared on an ordinary message: {v}");
    }
}

#[test]
fn a_database_from_before_the_drain_upgrades_in_place() {
    let dir = std::env::temp_dir().join(format!("amb-drain-upgrade-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("old.db");
    {
        let c = rusqlite::Connection::open(&db).unwrap();
        c.execute_batch(
            "CREATE TABLE messages(id TEXT PRIMARY KEY, ts TEXT NOT NULL, sender TEXT NOT NULL,
               recipient TEXT NOT NULL, kind TEXT NOT NULL, subject TEXT NOT NULL, body TEXT NOT NULL,
               reply_to TEXT NOT NULL DEFAULT '');
             INSERT INTO messages VALUES('20260101T000000000-000000001','2026-01-01T00:00:00.000Z',
               'machine-a/a','machine-a/b','fyi','old','b','');",
        )
        .unwrap();
    }
    let s = Store::open(db.to_str().unwrap()).unwrap();
    let m = s.by_id("20260101T000000000-000000001").unwrap().unwrap();
    assert_eq!((m.subject.as_str(), m.drained_from), ("old", None));
}
