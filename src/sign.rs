//! Signed senders: Ed25519 over a canonical encoding of a request. Design: `docs/signed-senders.md`;
//! the encoding another client must reproduce is in `docs/usage.md`.
//!
//! The broker holds public keys only, loaded from a file at start (`Signers::from_file`); nothing on
//! the wire can add one. A client holds a private key in a file only its own operating-system
//! account can read (`load_key`).
//!
//! Keys and signatures travel as lower-case hex: 64 characters for a key, 128 for a signature. Hex
//! rather than base64 so no encoding crate is needed and no padding or alphabet variant can differ
//! between implementations.

use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use std::collections::HashMap;
use std::sync::Mutex;

/// How far a request's timestamp may be from the broker's clock, either way, and so how long a
/// signature is remembered to refuse a replay of it.
pub const WINDOW_SECS: i64 = 120;

/// Prefixed to every signed encoding, so a signature made for this scheme is never also valid
/// for some other use of the same key. Bump the `v1` if the encoding ever changes.
const DOMAIN: &[u8] = b"agent-msg-bus signed request v1\0";

/// The encoding of a request that carries a repeat key (`Fields::key`). A version of its own, so a
/// signature that does not cover the key never verifies for a request that has one, and every
/// request without a key is encoded exactly as it was before keys existed.
const DOMAIN_KEYED: &[u8] = b"agent-msg-bus signed request v2\0";

/// What a signature covers. A request's route is part of it, so a signature for `send` cannot be
/// replayed as a `timer` or a `withdraw`. A field that does not apply to a route is the empty
/// string.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Fields<'a> {
    /// `send`, `replace`, `withdraw`, `timer` or `timer/cancel`.
    pub route: &'a str,
    pub from: &'a str,
    pub to: &'a str,
    pub kind: &'a str,
    pub subject: &'a str,
    pub body: &'a str,
    pub reply_to: &'a str,
    /// A delivery receipt was asked for.
    pub receipt: bool,
    /// The id of the message being replaced or withdrawn.
    pub target: &'a str,
    /// A timer's `at`, exactly as sent.
    pub at: &'a str,
    /// A timer's `in_secs`, in decimal, or empty.
    pub in_secs: &'a str,
    /// A send's repeat key, or empty when it has none (a key is never empty). It decides the
    /// version of the encoding; see [`canonical`].
    pub key: &'a str,
}

/// The bytes that are signed: [`DOMAIN`], then each of these in order as a 4-byte big-endian
/// length and that many UTF-8 bytes: route, from, to, kind, subject, body, reply_to, receipt (`1`
/// or `0`), target, at, in_secs, signed_at (Unix seconds in decimal). Length-prefixed, so no value
/// can run into the next one.
///
/// With a repeat key it is version 2: the same list with the key between in_secs and signed_at,
/// after a prefix that says `v2`.
pub fn canonical(f: &Fields, signed_at: i64) -> Vec<u8> {
    let keyed = !f.key.is_empty();
    let mut out = if keyed { DOMAIN_KEYED } else { DOMAIN }.to_vec();
    let signed_at = signed_at.to_string();
    let mut parts = vec![
        f.route,
        f.from,
        f.to,
        f.kind,
        f.subject,
        f.body,
        f.reply_to,
        if f.receipt { "1" } else { "0" },
        f.target,
        f.at,
        f.in_secs,
    ];
    if keyed {
        parts.push(f.key);
    }
    parts.push(&signed_at);
    for part in parts {
        out.extend_from_slice(&(part.len() as u32).to_be_bytes());
        out.extend_from_slice(part.as_bytes());
    }
    out
}

pub fn to_hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes.iter().fold(String::with_capacity(bytes.len() * 2), |mut s, b| {
        let _ = write!(s, "{b:02x}");
        s
    })
}

/// `n` bytes from `s`, which must be exactly `2n` hex digits (either case).
pub fn from_hex<const N: usize>(s: &str) -> Result<[u8; N], String> {
    let s = s.trim();
    if s.len() != N * 2 || !s.is_ascii() {
        return Err(format!("expected {} hex characters, found {}", N * 2, s.len()));
    }
    let mut out = [0u8; N];
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&s[i * 2..i * 2 + 2], 16)
            .map_err(|_| "not hexadecimal".to_string())?;
    }
    Ok(out)
}

/// A new private key from the operating system's random source. Used by `key new`; tests call it
/// too, at run time, so no key is ever committed.
pub fn new_key() -> Result<SigningKey, String> {
    let mut seed = [0u8; 32];
    getrandom::fill(&mut seed).map_err(|e| format!("no random bytes from the system: {e}"))?;
    Ok(SigningKey::from_bytes(&seed))
}

/// The private key in `path`: its 32-byte seed as 64 hex characters, surrounding whitespace ignored.
pub fn load_key(path: &str) -> Result<SigningKey, String> {
    let raw = std::fs::read_to_string(path)
        .map_err(|e| format!("cannot read signing key file {path}: {e}"))?;
    let seed: [u8; 32] =
        from_hex(&raw).map_err(|e| format!("signing key file {path} is not a private key: {e}"))?;
    Ok(SigningKey::from_bytes(&seed))
}

pub fn public_hex(key: &SigningKey) -> String {
    to_hex(&key.verifying_key().to_bytes())
}

/// The signature over `f` and `signed_at`, as 128 hex characters.
pub fn sign(key: &SigningKey, f: &Fields, signed_at: i64) -> String {
    to_hex(&key.sign(&canonical(f, signed_at)).to_bytes())
}

/// The addresses that must sign, with their public keys, and the signatures seen lately.
pub struct Signers {
    keys: HashMap<String, VerifyingKey>,
    /// Signature (hex) -> the time it was made, for every valid one within the window. In memory
    /// only: a broker restart forgets it, so a request captured just before a restart can be
    /// replayed once, inside the window, after it.
    seen: Mutex<HashMap<String, i64>>,
}

impl Signers {
    /// No keyed addresses: every request is as it was before signing existed.
    pub fn none() -> Signers {
        Signers { keys: HashMap::new(), seen: Mutex::new(HashMap::new()) }
    }

    /// From a JSON object `{"<address>": "<64 hex characters of the Ed25519 public key>"}`. A bad
    /// entry is an error naming it: a broker must not start with an address it was told to protect
    /// quietly unprotected.
    pub fn from_file(path: &str) -> Result<Signers, String> {
        let raw = std::fs::read_to_string(path)
            .map_err(|e| format!("cannot read keys file {path}: {e}"))?;
        let map: HashMap<String, String> = serde_json::from_str(&raw)
            .map_err(|e| format!("keys file {path} is not a JSON object of address to key: {e}"))?;
        let mut keys = HashMap::new();
        for (addr, hex) in map {
            let bytes: [u8; 32] = from_hex(&hex)
                .map_err(|e| format!("keys file {path}: the key for {addr} is not valid: {e}"))?;
            let key = VerifyingKey::from_bytes(&bytes)
                .map_err(|e| format!("keys file {path}: the key for {addr} is not a point: {e}"))?;
            keys.insert(addr, key);
        }
        Ok(Signers { keys, seen: Mutex::new(HashMap::new()) })
    }

    pub fn is_keyed(&self, addr: &str) -> bool {
        self.keys.contains_key(addr)
    }

    pub fn len(&self) -> usize {
        self.keys.len()
    }

    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    /// Check a request's signature for its `from` address at `now` (Unix seconds). `Err` is the
    /// reason, in words for the sender. The order is deliberate: the clock first, so a stale
    /// capture is named for what it is; then the signature; and only a valid signature is
    /// remembered, so garbage cannot fill the seen-set.
    pub fn verify(&self, f: &Fields, sig_hex: &str, signed_at: i64, now: i64) -> Result<(), String> {
        let Some(key) = self.keys.get(f.from) else {
            return Err(format!(
                "no public key is configured for {}: a signed request is only for an address the \
                 broker holds a key for",
                f.from
            ));
        };
        if (now - signed_at).abs() > WINDOW_SECS {
            return Err(format!(
                "signed_at {signed_at} is more than {WINDOW_SECS} s from the broker's clock ({now}): \
                 check this machine's clock, and sign afresh for every request"
            ));
        }
        let sig_bytes: [u8; 64] =
            from_hex(sig_hex).map_err(|e| format!("the signature is not valid hex of 64 bytes: {e}"))?;
        let sig = Signature::from_bytes(&sig_bytes);
        key.verify_strict(&canonical(f, signed_at), &sig)
            .map_err(|_| format!("the signature does not verify against the key held for {}", f.from))?;
        let mut seen = self.seen.lock().unwrap();
        seen.retain(|_, at| (now - *at).abs() <= WINDOW_SECS);
        if seen.insert(to_hex(&sig_bytes), signed_at).is_some() {
            return Err("this signature was already used: a signed request is accepted once; \
                        sign afresh for every request"
                .into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fields() -> Fields<'static> {
        Fields {
            route: "send",
            from: "m/a",
            to: "m/b",
            kind: "fyi",
            subject: "s",
            body: "b",
            ..Default::default()
        }
    }

    fn signers_for(addr: &str, key: &SigningKey) -> Signers {
        let mut s = Signers::none();
        s.keys.insert(addr.to_string(), key.verifying_key());
        s
    }

    /// RFC 8032 section 7.1, test 1: Ed25519 is deterministic, so the same seed must give the
    /// same public key and signature in every build. A dependency upgrade that changed either
    /// would split clients and brokers on different builds.
    #[test]
    fn the_rfc_8032_vector_and_our_own_signature_stay_byte_for_byte() {
        let seed: [u8; 32] =
            from_hex("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60").unwrap();
        let key = SigningKey::from_bytes(&seed);
        assert_eq!(public_hex(&key), "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a");
        assert_eq!(
            to_hex(&key.sign(b"").to_bytes()),
            "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e065224901555fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b"
        );
        // Our wire signature over the canonical encoding, recorded from the ed25519-dalek 2.2 build.
        assert_eq!(sign(&key, &fields(), 1_797_000_000),
            "73a0047422cb8c4b1de5ab2dbe4cd10a341029b3dac254c2d876e96e9e02cdd5293c6c67f106a1607eb958d6cc7990af1b4d2f138e03a6fa7e09dc4808f33906"
        );
    }

    #[test]
    fn the_encoding_is_the_domain_then_each_field_length_prefixed() {
        let f = Fields { route: "send", from: "a", to: "bc", receipt: true, ..Default::default() };
        let got = canonical(&f, 1234);
        let mut want = b"agent-msg-bus signed request v1\0".to_vec();
        for part in ["send", "a", "bc", "", "", "", "", "1", "", "", "", "1234"] {
            want.extend_from_slice(&(part.len() as u32).to_be_bytes());
            want.extend_from_slice(part.as_bytes());
        }
        assert_eq!(got, want);
    }

    #[test]
    fn a_repeat_key_makes_it_version_2_with_the_key_before_the_time() {
        let f = Fields { route: "send", from: "a", to: "bc", key: "k1", ..Default::default() };
        let mut want = b"agent-msg-bus signed request v2\0".to_vec();
        for part in ["send", "a", "bc", "", "", "", "", "0", "", "", "", "k1", "1234"] {
            want.extend_from_slice(&(part.len() as u32).to_be_bytes());
            want.extend_from_slice(part.as_bytes());
        }
        assert_eq!(canonical(&f, 1234), want);
    }

    #[test]
    fn moving_a_byte_between_neighbouring_fields_changes_the_encoding() {
        let a = Fields { subject: "ab", body: "c", ..fields() };
        let b = Fields { subject: "a", body: "bc", ..fields() };
        assert_ne!(canonical(&a, 1), canonical(&b, 1));
    }

    #[test]
    fn hex_round_trips_and_rejects_wrong_lengths_and_digits() {
        let b: [u8; 4] = from_hex("00ff10Ab").unwrap();
        assert_eq!(b, [0, 255, 16, 171]);
        assert_eq!(to_hex(&b), "00ff10ab");
        assert!(from_hex::<4>("00ff10").is_err());
        assert!(from_hex::<2>("zzzz").is_err());
        assert!(from_hex::<2>("\u{e9}\u{e9}").is_err());
    }

    #[test]
    fn a_signature_verifies_once_and_a_second_use_is_refused() {
        let key = new_key().unwrap();
        let s = signers_for("m/a", &key);
        let sig = sign(&key, &fields(), 1000);
        assert_eq!(s.verify(&fields(), &sig, 1000, 1000), Ok(()));
        let again = s.verify(&fields(), &sig, 1000, 1001).unwrap_err();
        assert!(again.contains("already used"), "{again}");
    }

    #[test]
    fn a_changed_field_a_wrong_key_or_a_wrong_route_does_not_verify() {
        let key = new_key().unwrap();
        let s = signers_for("m/a", &key);
        let sig = sign(&key, &fields(), 1000);
        let changed = Fields { body: "other", ..fields() };
        assert!(s.verify(&changed, &sig, 1000, 1000).unwrap_err().contains("does not verify"));
        let as_timer = Fields { route: "timer", ..fields() };
        assert!(s.verify(&as_timer, &sig, 1000, 1000).is_err());
        assert!(s.verify(&fields(), &sig, 1001, 1001).is_err());
        let other = new_key().unwrap();
        let theirs = sign(&other, &fields(), 1000);
        assert!(s.verify(&fields(), &theirs, 1000, 1000).is_err());
    }

    #[test]
    fn a_timestamp_outside_the_window_is_refused_either_way_and_inside_is_not() {
        let key = new_key().unwrap();
        let s = signers_for("m/a", &key);
        let old = sign(&key, &fields(), 1000);
        assert!(s.verify(&fields(), &old, 1000, 1000 + WINDOW_SECS + 1).unwrap_err().contains("clock"));
        let future = sign(&key, &fields(), 5000);
        assert!(s.verify(&fields(), &future, 5000, 5000 - WINDOW_SECS - 1).unwrap_err().contains("clock"));
        let edge = sign(&key, &fields(), 9000);
        assert_eq!(s.verify(&fields(), &edge, 9000, 9000 + WINDOW_SECS), Ok(()));
    }

    #[test]
    fn a_refused_signature_is_not_remembered_and_old_ones_are_forgotten() {
        let key = new_key().unwrap();
        let s = signers_for("m/a", &key);
        let sig = sign(&key, &fields(), 1000);
        assert!(s.verify(&fields(), &sig, 1000, 1000 + WINDOW_SECS + 5).is_err());
        assert_eq!(s.seen.lock().unwrap().len(), 0);
        assert_eq!(s.verify(&fields(), &sig, 1000, 1000), Ok(()));
        let later = sign(&key, &Fields { subject: "t", ..fields() }, 2000);
        assert_eq!(s.verify(&Fields { subject: "t", ..fields() }, &later, 2000, 2000), Ok(()));
        assert_eq!(s.seen.lock().unwrap().len(), 1, "the first one aged out of the window");
    }

    #[test]
    fn an_address_without_a_key_is_named_in_the_refusal() {
        let s = Signers::none();
        let key = new_key().unwrap();
        let sig = sign(&key, &fields(), 1);
        assert!(s.verify(&fields(), &sig, 1, 1).unwrap_err().contains("m/a"));
    }

    #[test]
    fn the_keys_file_loads_and_a_bad_entry_names_its_address() {
        let dir = crate::scratch::scratch(&format!("amb-sign-keys-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let key = new_key().unwrap();
        let good = dir.join("good.json");
        std::fs::write(&good, format!(r#"{{"m/a":"{}"}}"#, public_hex(&key))).unwrap();
        let s = Signers::from_file(good.to_str().unwrap()).unwrap();
        assert!(s.is_keyed("m/a") && !s.is_keyed("m/b") && s.len() == 1);
        let bad = dir.join("bad.json");
        std::fs::write(&bad, r#"{"m/zz":"abcd"}"#).unwrap();
        let err = Signers::from_file(bad.to_str().unwrap()).err().unwrap();
        assert!(err.contains("m/zz"), "{err}");
        assert!(Signers::from_file(dir.join("missing.json").to_str().unwrap()).is_err());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_private_key_file_round_trips() {
        let dir = crate::scratch::scratch(&format!("amb-sign-priv-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let key = new_key().unwrap();
        let p = dir.join("k");
        std::fs::write(&p, format!("{}\n", to_hex(&key.to_bytes()))).unwrap();
        assert_eq!(load_key(p.to_str().unwrap()).unwrap().to_bytes(), key.to_bytes());
        std::fs::write(&p, "not a key").unwrap();
        assert!(load_key(p.to_str().unwrap()).is_err());
        let _ = std::fs::remove_dir_all(dir);
    }
}
