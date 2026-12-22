//! The store's open path may only ADD to a database. This is what makes a rollback to the previous
//! build a matter of swapping the binary: an older build opening a newer database sees tables and
//! columns it never names, and its own INSERTs still satisfy every constraint. The unattended broker
//! update (docs/broker-auto-update.md) relies on it for every release, patches included, because the
//! storage may change in a patch (CHANGELOG, version rules).
//!
//! Three checks: the migration SQL itself (nothing is dropped or renamed, every added column is
//! nullable or defaulted, every creation is guarded), an old-schema database opening under the
//! current code with its rows intact, and every column outside the original set being one an older
//! INSERT can leave out. The check that the PREVIOUS RELEASE's binary opens a new database and does a
//! round trip runs in CI (.github/workflows/ci.yml, job `downgrade`).

mod common;

use agent_msg_bus::store::{NewMessage, Store};
use rusqlite::Connection;

/// The text of `Store::open`, comments removed, as it is in the source.
fn open_path_sql() -> String {
    let src = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/src/store.rs")).unwrap();
    let start = src.find("pub fn open(path: &str)").expect("Store::open is in src/store.rs");
    let end = start + src[start..].find("Ok(Store { conn })").expect("the end of Store::open");
    src[start..end]
        .lines()
        .map(|l| {
            let l = l.trim_start();
            if l.starts_with("//") {
                return String::new();
            }
            // SQL comments inside the string literals
            l.split("--").next().unwrap_or("").to_string()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn temp_db(name: &str) -> String {
    let d = common::scratch(&format!("amb-schema-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d.join("bus.db").to_string_lossy().into_owned()
}

#[test]
fn the_open_path_only_adds() {
    let sql = open_path_sql().to_uppercase();
    for word in ["DROP ", "RENAME", "ALTER COLUMN", "DELETE FROM", "TRUNCATE", "VACUUM"] {
        assert!(!sql.contains(word), "the open path contains {word:?}: a downgrade could no longer open the database");
    }
    // Every table and index is created only if absent.
    for kind in ["CREATE TABLE", "CREATE INDEX", "CREATE UNIQUE INDEX"] {
        for (i, _) in sql.match_indices(kind) {
            let rest = &sql[i + kind.len()..];
            assert!(rest.trim_start().starts_with("IF NOT EXISTS"), "{kind} without IF NOT EXISTS near: {}", &rest[..60.min(rest.len())]);
        }
    }
    // Every added column is nullable or has a default, so an older INSERT that leaves it out succeeds.
    let adds: Vec<&str> = sql.match_indices("ADD COLUMN").map(|(i, _)| {
        let rest = &sql[i..];
        &rest[..rest.find(';').or_else(|| rest.find('"')).unwrap_or(rest.len())]
    }).collect();
    assert!(adds.len() >= 10, "found only {} ADD COLUMN statements: the check is not reading the migrations", adds.len());
    for a in adds {
        assert!(!a.contains("NOT NULL") || a.contains("DEFAULT"), "NOT NULL without DEFAULT: {a}");
    }
}

/// Only these columns may be NOT NULL without a default, in the tables an old build already knows:
/// they are the original ones, which an old build's INSERT names.
fn original_required(table: &str) -> &'static [&'static str] {
    match table {
        "messages" => &["ts", "sender", "recipient", "kind", "subject", "body"],
        "cursors" => &["up_to"],
        "aliases" => &["target", "created_at"],
        "timers" => &["due", "set_at", "sender", "recipient", "kind", "subject", "body"],
        "registry" => &["session_id", "machine", "repo", "cwd", "pid", "registered_at"],
        _ => &[],
    }
}

#[test]
fn a_new_column_in_an_old_table_never_requires_a_value() {
    let path = temp_db("fresh");
    drop(Store::open(&path).unwrap());
    let conn = Connection::open(&path).unwrap();
    let mut examined = 0;
    for table in ["messages", "cursors", "aliases", "timers", "registry"] {
        let mut stmt = conn.prepare(&format!("SELECT name, \"notnull\", dflt_value, pk FROM pragma_table_info('{table}')")).unwrap();
        let cols: Vec<(String, i64, Option<String>, i64)> = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        for (name, notnull, dflt, pk) in cols {
            examined += 1;
            if notnull == 1 && dflt.is_none() && pk == 0 {
                assert!(original_required(table).contains(&name.as_str()), "{table}.{name} is NOT NULL with no default and is not an original column");
            }
        }
    }
    assert!(examined > 30, "only {examined} columns examined");
}

#[test]
fn an_old_schema_database_opens_with_its_rows_and_gains_columns() {
    let path = temp_db("old");
    {
        // The schema of the first release: base columns only.
        let c = Connection::open(&path).unwrap();
        c.execute_batch(
            "CREATE TABLE messages(id TEXT PRIMARY KEY, ts TEXT NOT NULL, sender TEXT NOT NULL, recipient TEXT NOT NULL,
               kind TEXT NOT NULL, subject TEXT NOT NULL, body TEXT NOT NULL, reply_to TEXT NOT NULL DEFAULT '');
             CREATE TABLE cursors(addr TEXT PRIMARY KEY, up_to TEXT NOT NULL);
             CREATE TABLE registry(addr TEXT PRIMARY KEY, session_id TEXT NOT NULL, machine TEXT NOT NULL, repo TEXT NOT NULL,
               cwd TEXT NOT NULL, pid INTEGER NOT NULL, registered_at TEXT NOT NULL);
             INSERT INTO messages VALUES('20200101T000000000-000000001','2020-01-01T00:00:00Z','m/a','m/b','fyi','old subject','old body','');
             INSERT INTO registry VALUES('m/b','s','m','r','/','1','2020-01-01T00:00:00Z');",
        )
        .unwrap();
    }
    let store = Store::open(&path).expect("an old-schema database opens under the current code");
    let unread = store.pending_for("m/b").unwrap();
    assert_eq!(unread.len(), 1, "the old message is still there and unread");
    assert_eq!(unread[0].body, "old body");
    let id = store
        .send(&NewMessage { from: "m/a".into(), to: "m/b".into(), kind: "fyi".into(), subject: "s".into(), body: "new".into(), reply_to: String::new() })
        .unwrap();
    assert!(id > unread[0].id, "a new message sorts after the old one");
    drop(store);
    let conn = Connection::open(&path).unwrap();
    for (table, col) in [("messages", "signed_by"), ("messages", "drained_from"), ("messages", "to_self"), ("registry", "provisional"), ("registry", "version")] {
        let n: i64 = conn.query_row(&format!("SELECT count(*) FROM pragma_table_info('{table}') WHERE name = '{col}'"), [], |r| r.get(0)).unwrap();
        assert_eq!(n, 1, "{table}.{col} was added");
    }
    let old: String = conn.query_row("SELECT subject FROM messages WHERE id = '20200101T000000000-000000001'", [], |r| r.get(0)).unwrap();
    assert_eq!(old, "old subject", "the old row is unchanged");
}
