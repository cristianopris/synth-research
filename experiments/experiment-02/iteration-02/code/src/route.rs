//! The driver's encoding half: a harness request (USER-ACTIONS.md sections 2 and 3) becomes a cell request
//! (IMPLEMENTATION-SPEC-2.md section 5.1) plus its home shard (section 1). Anything malformed is `Err(())`,
//! which the driver answers `invalid` itself.
use crate::proto::{Fields, shard_of_handle, shard_of_uuid};
use crate::wire;
use serde_json::Value;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// A change: goes to the primary of its home group.
    Change,
    /// `request_outcome`: goes to the primary of the home group of the request it names.
    Outcome,
    /// A read: goes to any serving member of the subject's group.
    Read,
}

#[derive(Debug, Clone)]
pub struct Act {
    /// The acting user; `None` only for `register`.
    pub user: Option<Uuid>,
    /// The request key (nil for reads); for `request_outcome` the key being asked about.
    pub key: Uuid,
    pub deadline_ms: u32,
    pub fields: Fields,
    /// SHA-256 of the canonical `{"action":..,"args":..}`, for changes.
    pub args_hash: Option<[u8; 32]>,
    /// Home (changes) or subject (reads) shard, zero-based; the group is `home + 1`.
    pub home: usize,
    pub kind: Kind,
}

impl Act {
    pub fn op(&self) -> u8 {
        self.fields.op()
    }
}

fn s<'a>(v: &'a Value, k: &str) -> Option<&'a str> {
    v.get(k)?.as_str()
}
fn id(v: &Value, k: &str) -> Option<Uuid> {
    Uuid::parse_str(s(v, k)?).ok()
}
/// `{"author_id":.., "post_id":..}` under `k`.
fn post_ref(v: &Value, k: &str) -> Option<(Uuid, Uuid)> {
    let p = v.get(k)?;
    Some((id(p, "author_id")?, id(p, "post_id")?))
}
/// `{"comment_id":.., "top_comment_id":..}` under `k`.
fn comment_ref(v: &Value, k: &str) -> Option<(Uuid, Uuid)> {
    let c = v.get(k)?;
    Some((id(c, "comment_id")?, id(c, "top_comment_id")?))
}
/// An optional cursor: absent or null is the first page (empty string).
fn cursor(v: &Value) -> Option<String> {
    match v.get("cursor") {
        None | Some(Value::Null) => Some(String::new()),
        Some(Value::String(c)) => Some(c.clone()),
        _ => None,
    }
}

fn default_deadline(action: &str) -> u32 {
    match action {
        "read_feed" => 500,
        a if wire::is_change(a) => 1000,
        _ => 5000,
    }
}

/// The home shard of the change `action` with `args` done by `user` (spec section 1). Reads are not handled here.
fn change_home(action: &str, user: Option<Uuid>, args: &Value, k: usize) -> Option<usize> {
    match action {
        "register" => Some(shard_of_handle(s(args, "handle")?, k)),
        "comment" | "reply" | "delete_comment" => Some(shard_of_uuid(&post_ref(args, "post")?.0, k)),
        "change_display_name" | "delete_account" | "follow" | "unfollow" | "block" | "unblock" | "like" | "unlike"
        | "create_post" | "delete_post" => Some(shard_of_uuid(&user?, k)),
        _ => None,
    }
}

/// Parse a harness request body for a deployment of `k` groups.
pub fn parse_act(body: &[u8], k: usize) -> Result<Act, ()> {
    let v: Value = serde_json::from_slice(body).map_err(|_| ())?;
    let action = s(&v, "action").ok_or(())?;
    let user = match v.get("user") {
        None | Some(Value::Null) => None,
        Some(Value::String(u)) => Some(Uuid::parse_str(u).map_err(|_| ())?),
        _ => return Err(()),
    };
    let deadline_ms = match v.get("deadline_ms") {
        None | Some(Value::Null) => default_deadline(action),
        Some(d) => d.as_u64().ok_or(())?.min(u32::MAX as u64) as u32,
    };
    let args = match v.get("args") {
        None | Some(Value::Null) => Value::Object(Default::default()),
        Some(a) if a.is_object() => a.clone(),
        _ => return Err(()),
    };
    let top_key = match v.get("key") {
        None | Some(Value::Null) => None,
        Some(Value::String(k)) => Some(Uuid::parse_str(k).map_err(|_| ())?),
        _ => return Err(()),
    };
    let a = &args;

    // request_outcome: the request it names decides the home
    if action == "request_outcome" {
        user.ok_or(())?;
        let named = s(a, "action").ok_or(())?;
        if !wire::is_change(named) {
            return Err(());
        }
        let named_args = match a.get("args") {
            None | Some(Value::Null) => Value::Object(Default::default()),
            Some(x) if x.is_object() => x.clone(),
            _ => return Err(()),
        };
        let key = match a.get("key") {
            Some(Value::String(k)) => Uuid::parse_str(k).map_err(|_| ())?,
            _ => top_key.ok_or(())?,
        };
        let home = change_home(named, user, &named_args, k).ok_or(())?;
        return Ok(Act {
            user,
            key,
            deadline_ms,
            fields: Fields::RequestOutcome,
            args_hash: None,
            home,
            kind: Kind::Outcome,
        });
    }

    let is_change = wire::is_change(action);
    let (fields, read_home): (Fields, Option<usize>) = match action {
        "register" => (Fields::Register { handle: s(a, "handle").ok_or(())?.into(), display_name: s(a, "display_name").ok_or(())?.into() }, None),
        "change_display_name" => (Fields::ChangeDisplayName { display_name: s(a, "display_name").ok_or(())?.into() }, None),
        "delete_account" => (Fields::DeleteAccount, None),
        "follow" => (Fields::Follow { target: id(a, "target").ok_or(())? }, None),
        "unfollow" => (Fields::Unfollow { target: id(a, "target").ok_or(())? }, None),
        "block" => (Fields::Block { target: id(a, "target").ok_or(())? }, None),
        "unblock" => (Fields::Unblock { target: id(a, "target").ok_or(())? }, None),
        "create_post" => {
            let media = match a.get("media") {
                None | Some(Value::Null) => None,
                Some(Value::String(m)) => Some(m.clone()),
                _ => return Err(()),
            };
            (Fields::CreatePost { text: s(a, "text").ok_or(())?.into(), media }, None)
        }
        "delete_post" => {
            let (author, post) = post_ref(a, "post").ok_or(())?;
            (Fields::DeletePost { author, post }, None)
        }
        "like" => {
            let (author, post) = post_ref(a, "post").ok_or(())?;
            (Fields::Like { author, post }, None)
        }
        "unlike" => {
            let (author, post) = post_ref(a, "post").ok_or(())?;
            (Fields::Unlike { author, post }, None)
        }
        "comment" => {
            let (author, post) = post_ref(a, "post").ok_or(())?;
            (Fields::Comment { author, post, text: s(a, "text").ok_or(())?.into() }, None)
        }
        "reply" => {
            let (author, post) = post_ref(a, "post").ok_or(())?;
            let (parent, top) = comment_ref(a, "parent").ok_or(())?;
            (Fields::Reply { author, post, parent, top, text: s(a, "text").ok_or(())?.into() }, None)
        }
        "delete_comment" => {
            let (author, post) = post_ref(a, "post").ok_or(())?;
            let (comment, top) = comment_ref(a, "comment").ok_or(())?;
            (Fields::DeleteComment { author, post, comment, top }, None)
        }
        // reads: the subject decides the group
        "lookup_user" => {
            let u = id(a, "user_id").ok_or(())?;
            (Fields::LookupUser { user_id: u }, Some(shard_of_uuid(&u, k)))
        }
        "lookup_handle" => {
            let h = s(a, "handle").ok_or(())?;
            (Fields::LookupHandle { handle: h.into() }, Some(shard_of_handle(h, k)))
        }
        "list_following" => (Fields::ListFollowing { cursor: cursor(a).ok_or(())? }, Some(shard_of_uuid(&user.ok_or(())?, k))),
        "read_post" => {
            let (author, post) = post_ref(a, "post").ok_or(())?;
            (Fields::ReadPost { author, post }, Some(shard_of_uuid(&author, k)))
        }
        "read_comments" => {
            let (author, post) = post_ref(a, "post").ok_or(())?;
            (Fields::ReadComments { author, post, cursor: cursor(a).ok_or(())? }, Some(shard_of_uuid(&author, k)))
        }
        "read_replies" => {
            let (author, post) = post_ref(a, "post").ok_or(())?;
            let (comment, top) = comment_ref(a, "comment").ok_or(())?;
            (
                Fields::ReadReplies { author, post, comment, top, cursor: cursor(a).ok_or(())? },
                Some(shard_of_uuid(&author, k)),
            )
        }
        "read_feed" => (Fields::ReadFeed { cursor: cursor(a).ok_or(())? }, Some(shard_of_uuid(&user.ok_or(())?, k))),
        "read_author_posts" => {
            let author = id(a, "author_id").ok_or(())?;
            (Fields::ReadAuthorPosts { author, cursor: cursor(a).ok_or(())? }, Some(shard_of_uuid(&author, k)))
        }
        _ => return Err(()),
    };

    // every action except register is done by a known user
    if action != "register" {
        user.ok_or(())?;
    }
    let (key, args_hash, home, kind) = if is_change {
        let key = top_key.ok_or(())?;
        let home = change_home(action, user, a, k).ok_or(())?;
        (key, Some(wire::request_hash(action, a)), home, Kind::Change)
    } else {
        (Uuid::nil(), None, read_home.ok_or(())?, Kind::Read)
    };
    Ok(Act { user: if action == "register" { None } else { user }, key, deadline_ms, fields, args_hash, home, kind })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::op;
    use serde_json::json;

    const K: usize = 3;
    fn u(n: u128) -> Uuid {
        Uuid::from_u128(n)
    }
    fn parse(v: Value) -> Result<Act, ()> {
        parse_act(&serde_json::to_vec(&v).unwrap(), K)
    }
    fn pref(a: Uuid, p: Uuid) -> Value {
        json!({"author_id": a, "post_id": p})
    }
    fn cref(c: Uuid, t: Uuid) -> Value {
        json!({"comment_id": c, "top_comment_id": t})
    }

    #[test]
    fn homes_of_all_actions() {
        let (me, other, author, post, c, t) = (u(1001), u(2002), u(3003), u(4004), u(5005), u(6006));
        let key = u(77);
        let sh = |x: Uuid| shard_of_uuid(&x, K);
        let cases: Vec<(Value, u8, usize, Kind)> = vec![
            (json!({"user": null, "action": "register", "args": {"handle": "alice_1", "display_name": "A"}, "key": key}),
                op::REGISTER, shard_of_handle("alice_1", K), Kind::Change),
            (json!({"user": me, "action": "change_display_name", "args": {"display_name": "B"}, "key": key}), op::CHANGE_DISPLAY_NAME, sh(me), Kind::Change),
            (json!({"user": me, "action": "delete_account", "args": {}, "key": key}), op::DELETE_ACCOUNT, sh(me), Kind::Change),
            (json!({"user": me, "action": "lookup_user", "args": {"user_id": other}}), op::LOOKUP_USER, sh(other), Kind::Read),
            (json!({"user": me, "action": "lookup_handle", "args": {"handle": "bob_2"}}), op::LOOKUP_HANDLE, shard_of_handle("bob_2", K), Kind::Read),
            (json!({"user": me, "action": "follow", "args": {"target": other}, "key": key}), op::FOLLOW, sh(me), Kind::Change),
            (json!({"user": me, "action": "unfollow", "args": {"target": other}, "key": key}), op::UNFOLLOW, sh(me), Kind::Change),
            (json!({"user": me, "action": "block", "args": {"target": other}, "key": key}), op::BLOCK, sh(me), Kind::Change),
            (json!({"user": me, "action": "unblock", "args": {"target": other}, "key": key}), op::UNBLOCK, sh(me), Kind::Change),
            (json!({"user": me, "action": "list_following", "args": {}}), op::LIST_FOLLOWING, sh(me), Kind::Read),
            (json!({"user": me, "action": "create_post", "args": {"text": "hi", "media": null}, "key": key}), op::CREATE_POST, sh(me), Kind::Change),
            (json!({"user": me, "action": "delete_post", "args": {"post": pref(me, post)}, "key": key}), op::DELETE_POST, sh(me), Kind::Change),
            (json!({"user": me, "action": "read_post", "args": {"post": pref(author, post)}}), op::READ_POST, sh(author), Kind::Read),
            (json!({"user": me, "action": "like", "args": {"post": pref(author, post)}, "key": key}), op::LIKE, sh(me), Kind::Change),
            (json!({"user": me, "action": "unlike", "args": {"post": pref(author, post)}, "key": key}), op::UNLIKE, sh(me), Kind::Change),
            (json!({"user": me, "action": "comment", "args": {"post": pref(author, post), "text": "x"}, "key": key}), op::COMMENT, sh(author), Kind::Change),
            (json!({"user": me, "action": "reply", "args": {"post": pref(author, post), "parent": cref(c, t), "text": "x"}, "key": key}), op::REPLY, sh(author), Kind::Change),
            (json!({"user": me, "action": "delete_comment", "args": {"post": pref(author, post), "comment": cref(c, t)}, "key": key}), op::DELETE_COMMENT, sh(author), Kind::Change),
            (json!({"user": me, "action": "read_comments", "args": {"post": pref(author, post), "cursor": "abc"}}), op::READ_COMMENTS, sh(author), Kind::Read),
            (json!({"user": me, "action": "read_replies", "args": {"post": pref(author, post), "comment": cref(c, t)}}), op::READ_REPLIES, sh(author), Kind::Read),
            (json!({"user": me, "action": "read_feed", "args": {}}), op::READ_FEED, sh(me), Kind::Read),
            (json!({"user": me, "action": "read_author_posts", "args": {"author_id": author}}), op::READ_AUTHOR_POSTS, sh(author), Kind::Read),
            // request_outcome goes to the home of the request it names
            (json!({"user": me, "action": "request_outcome", "args": {"action": "like", "args": {"post": pref(author, post)}, "key": key}}), op::REQUEST_OUTCOME, sh(me), Kind::Outcome),
            (json!({"user": me, "action": "request_outcome", "args": {"action": "comment", "args": {"post": pref(author, post), "text": "x"}, "key": key}}), op::REQUEST_OUTCOME, sh(author), Kind::Outcome),
            (json!({"user": me, "action": "request_outcome", "args": {"action": "delete_comment", "args": {"post": pref(author, post), "comment": cref(c, t)}, "key": key}}), op::REQUEST_OUTCOME, sh(author), Kind::Outcome),
            (json!({"user": me, "action": "request_outcome", "args": {"action": "register", "args": {"handle": "alice_1"}, "key": key}}), op::REQUEST_OUTCOME, shard_of_handle("alice_1", K), Kind::Outcome),
        ];
        let mut ops = std::collections::BTreeSet::new();
        for (req, want_op, want_home, want_kind) in cases {
            let a = parse(req.clone()).unwrap_or_else(|_| panic!("rejected {req}"));
            assert_eq!(a.op(), want_op, "{req}");
            assert_eq!(a.home, want_home, "{req}");
            assert_eq!(a.kind, want_kind, "{req}");
            ops.insert(a.op());
            match a.kind {
                Kind::Change => {
                    assert_eq!(a.key, key);
                    assert!(a.args_hash.is_some());
                }
                Kind::Read => {
                    assert!(a.key.is_nil());
                    assert!(a.args_hash.is_none());
                }
                Kind::Outcome => {
                    assert_eq!(a.key, key);
                    assert!(a.args_hash.is_none());
                }
            }
            assert_eq!(a.user.is_none(), want_op == op::REGISTER);
        }
        assert_eq!(ops.len(), 23);
    }

    #[test]
    fn fields_carry_the_arguments() {
        let (me, author, post, c, t) = (u(1), u(2), u(3), u(4), u(5));
        let a = parse(json!({"user": me, "action": "reply", "args": {"post": pref(author, post), "parent": cref(c, t), "text": "yo"}, "key": u(9), "deadline_ms": 777})).unwrap();
        assert_eq!(a.deadline_ms, 777);
        assert_eq!(a.fields, Fields::Reply { author, post, parent: c, top: t, text: "yo".into() });
        let a = parse(json!({"user": me, "action": "read_replies", "args": {"post": pref(author, post), "comment": cref(c, t), "cursor": "k"}})).unwrap();
        assert_eq!(a.fields, Fields::ReadReplies { author, post, comment: c, top: t, cursor: "k".into() });
        assert_eq!(a.deadline_ms, 5000);
        let a = parse(json!({"user": me, "action": "read_feed", "args": {"cursor": null}})).unwrap();
        assert_eq!(a.fields, Fields::ReadFeed { cursor: String::new() });
        assert_eq!(a.deadline_ms, 500);
        let a = parse(json!({"user": me, "action": "create_post", "args": {"text": "t", "media": "m/1"}, "key": u(9)})).unwrap();
        assert_eq!(a.fields, Fields::CreatePost { text: "t".into(), media: Some("m/1".into()) });
        assert_eq!(a.deadline_ms, 1000);
        // args_hash is the iteration-1 request hash of the raw args
        let args = json!({"text": "t", "media": "m/1"});
        assert_eq!(a.args_hash, Some(wire::request_hash("create_post", &args)));
        // a missing `args` hashes like `{}`
        let x = parse(json!({"user": me, "action": "delete_account", "key": u(9)})).unwrap();
        let y = parse(json!({"user": me, "action": "delete_account", "args": {}, "key": u(9)})).unwrap();
        assert_eq!(x.args_hash, y.args_hash);
        // request_outcome with the key at top level
        let r = parse(json!({"user": me, "action": "request_outcome", "key": u(8), "args": {"action": "follow", "args": {"target": u(2)}}})).unwrap();
        assert_eq!(r.key, u(8));
    }

    #[test]
    fn malformed_requests_are_invalid() {
        let (me, author, post) = (u(1), u(2), u(3));
        let bad: Vec<Value> = vec![
            json!({"action": "read_feed"}),                                              // no user
            json!({"user": me}),                                                         // no action
            json!({"user": me, "action": "no_such_action", "args": {}}),
            json!({"user": "not-a-uuid", "action": "read_feed", "args": {}}),
            json!({"user": me, "action": "follow", "args": {"target": "zzz"}, "key": u(1)}),
            json!({"user": me, "action": "follow", "args": {}, "key": u(1)}),
            json!({"user": me, "action": "follow", "args": {"target": u(2)}}),            // change without key
            json!({"user": me, "action": "follow", "args": {"target": u(2)}, "key": "bad"}),
            json!({"user": me, "action": "register", "args": {"handle": "abc"}, "key": u(1)}), // no display_name
            json!({"user": null, "action": "like", "args": {"post": pref(author, post)}, "key": u(1)}),
            json!({"user": me, "action": "like", "args": {"post": {"author_id": author}}, "key": u(1)}),
            json!({"user": me, "action": "reply", "args": {"post": pref(author, post), "text": "x"}, "key": u(1)}),
            json!({"user": me, "action": "read_feed", "args": {"cursor": 5}}),
            json!({"user": me, "action": "read_feed", "args": [1, 2]}),
            json!({"user": me, "action": "create_post", "args": {"text": "x", "media": 5}, "key": u(1)}),
            json!({"user": me, "action": "request_outcome", "args": {"action": "read_feed", "args": {}, "key": u(1)}}),
            json!({"user": me, "action": "request_outcome", "args": {"action": "like", "args": {"post": pref(author, post)}}}),
            json!({"user": me, "action": "request_outcome", "args": {"action": "comment", "args": {}, "key": u(1)}}),
        ];
        for b in bad {
            assert!(parse(b.clone()).is_err(), "should be invalid: {b}");
        }
        assert!(parse_act(b"not json", K).is_err());
        assert!(parse_act(b"", K).is_err());
        assert!(parse_act(b"[]", K).is_err());
    }

    #[test]
    fn k_of_one_routes_everything_to_shard_zero() {
        let a = parse_act(
            &serde_json::to_vec(&json!({"user": u(1), "action": "read_post", "args": {"post": pref(u(2), u(3))}})).unwrap(),
            1,
        )
        .unwrap();
        assert_eq!(a.home, 0);
    }
}
