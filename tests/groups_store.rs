//! Group messages on the paths that move or settle mail: drain, receipts, migrate.
//! (docs/broadcast-groups.md; the sends themselves are in tests/groups.rs.)

use agent_msg_bus::store::{NewMessage, Registration, State, Store};
use time::{Duration, OffsetDateTime};

const REPO: &str = "machine-a/repo";
const S1: &str = "machine-a/repo.aaaaaaaa";
const SENDER: &str = "machine-b/sender";
const OUTSIDER: &str = "machine-c/repo";
const GROUP: &str = "group/home";

/// The four mailboxes, and `group/home` holding `members`.
fn world(members: &[&str]) -> Store {
    let s = Store::open(":memory:").unwrap();
    for a in [REPO, S1, SENDER, OUTSIDER] {
        s.register(&Registration {
            addr: a.into(),
            session_id: format!("sess-{a}"),
            machine: a.split('/').next().unwrap().into(),
            repo: "repo".into(),
            cwd: "/x".into(),
            pid: 1,
            version: "t".into(),
        })
        .unwrap();
    }
    for m in members {
        assert_eq!(s.list_add(GROUP, m).unwrap(), Ok(true));
    }
    s
}

fn to_group(subject: &str) -> NewMessage {
    NewMessage {
        from: SENDER.into(),
        to: GROUP.into(),
        kind: "fyi".into(),
        subject: subject.into(),
        body: "b".into(),
        reply_to: String::new(),
    }
}

fn unread(s: &Store, addr: &str) -> Vec<String> {
    s.pending_for(addr).unwrap().into_iter().map(|m| m.subject).collect()
}

/// S1 subscribed as a member of REPO and then went away, and is drained now.
fn drain_s1(s: &Store) -> usize {
    let now = OffsetDateTime::now_utc();
    s.note_subscription(S1, Some(REPO)).unwrap();
    s.note_disconnect(S1, now - Duration::hours(2)).unwrap();
    s.drain_session(S1, now).unwrap().len()
}

#[test]
fn draining_a_session_does_not_copy_a_group_message_its_repo_mailbox_already_has() {
    let s = world(&["machine-a/*"]);
    s.send(&to_group("to all")).unwrap();
    assert_eq!(unread(&s, S1), ["to all"]);
    assert_eq!(drain_s1(&s), 0, "the pattern reaches the repo mailbox too");
    assert_eq!(unread(&s, REPO), ["to all"], "once, not twice");
}

#[test]
fn draining_a_session_moves_a_group_message_only_it_was_sent_and_the_sender_can_still_follow_it() {
    let s = world(&["machine-a/repo.*"]);
    let id = s.send_signed(&to_group("to sessions"), true, None).unwrap();
    assert!(unread(&s, REPO).is_empty());
    assert_eq!(drain_s1(&s), 1);
    let moved = s.pending_for(REPO).unwrap();
    assert_eq!(moved.len(), 1);
    assert_eq!((moved[0].subject.as_str(), moved[0].to.as_str()), ("to sessions", REPO));
    assert!(unread(&s, OUTSIDER).is_empty(), "the copy is the repo's alone");
    assert_eq!(s.status(&id, SENDER).unwrap(), Ok(State::Unread));

    assert_eq!(s.ack(REPO, &moved[0].id).unwrap().len(), 1, "one receipt, for the copy");
    assert_eq!(s.status(&id, SENDER).unwrap(), Ok(State::Acked));
    assert_eq!(unread(&s, SENDER).len(), 1, "the sender holds the receipt");
}

#[test]
fn a_group_receipt_goes_out_once_at_the_first_members_ack_and_never_for_an_outsider() {
    let s = world(&["machine-a/*"]);
    let id = s.send_signed(&to_group("hi"), true, None).unwrap();
    assert!(s.ack(OUTSIDER, &id).unwrap().is_empty(), "an outsider's ack says nothing about it");
    assert_eq!(s.status(&id, SENDER).unwrap(), Ok(State::Unread));
    assert_eq!(s.ack(REPO, &id).unwrap().len(), 1);
    assert!(s.ack(S1, &id).unwrap().is_empty(), "one receipt per message");
    assert_eq!(s.status(&id, SENDER).unwrap(), Ok(State::Acked));
}

#[test]
fn a_member_that_migrates_keeps_the_group_mail_it_was_sent() {
    let s = world(&[OUTSIDER]);
    s.send(&to_group("before the move")).unwrap();
    s.migrate(OUTSIDER, "machine-c/renamed").unwrap();
    assert_eq!(unread(&s, "machine-c/renamed"), ["before the move"]);
    assert!(unread(&s, REPO).is_empty());
}
