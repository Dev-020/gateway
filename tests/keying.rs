//! Keying and branches (`src/keying.rs`; plan §4.3; brief #004 decisions 7 and 8).
//!
//! The first tests are ported from zephium-bridge `test/conversation.test.ts`, named after its
//! cases. The golden ids in
//! `tests/fixtures/keying/bridge_conversation_ids.json` were computed by the bridge's own
//! `computeConversationId` (`dist/conversation.js`, run with node; the bridge was not changed).

use axum::http::{HeaderMap, HeaderValue};
use gateway::config::ConversationKeyMode;
use gateway::handoff::{render_delta, render_full};
use gateway::keying::{
    BranchChoice, BranchView, ConversationKey, KeyError, MAX_BRANCHES, choose_branch,
    compute_conversation_id, conversation_key, delivered_history, extract_first_user_message,
    extract_system_prompt, message_equals, path_id,
};
use gateway::toolcall::ClientTools;
use serde_json::{Value, json};

/// The bridge test's `sampleRequest`.
fn sample_request() -> Value {
    json!({
        "model": "claude-code-bridge",
        "messages": [
            {"role": "system", "content": "System prompt instructions"},
            {"role": "user", "content": "What is the capital of France?"}
        ],
        "tools": [{"type": "function", "function": {
            "name": "lookup_fact", "description": "Lookup a fact", "parameters": {"type": "object"}}}],
        "tool_choice": "auto",
        "parallel_tool_calls": true,
        "max_tokens": 4096
    })
}

fn msgs(request: &Value) -> Vec<Value> {
    request["messages"].as_array().cloned().unwrap_or_default()
}

fn idle(id: u32, history: &[Value], last_used: u64) -> BranchView<'_> {
    BranchView {
        id,
        history,
        busy: false,
        last_used,
    }
}

fn busy(id: u32, history: &[Value], last_used: u64) -> BranchView<'_> {
    BranchView {
        id,
        history,
        busy: true,
        last_used,
    }
}

fn user(text: &str) -> Value {
    json!({"role": "user", "content": text})
}

fn assistant(text: &str) -> Value {
    json!({"role": "assistant", "content": text})
}

// ----- Ported from conversation.test.ts -----

/// `it('computes stable conversation id')`.
#[test]
fn computes_stable_conversation_id() {
    let req = sample_request();
    let id1 = compute_conversation_id(&req);
    let id2 = compute_conversation_id(&req.clone());
    assert!(id1.starts_with("c_") && id1.len() == 18, "{id1}");
    assert!(
        id1[2..]
            .chars()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()),
        "{id1}"
    );
    assert_eq!(id1, id2);
    // The same id the bridge computes for this request.
    assert_eq!(id1, "c_a96dcafa7c63956c");
}

/// `it('delivers fresh first turn on identical or shorter history …')`: an identical or a
/// shorter history extends no branch, so it is never a delta; the Idle branch is rewritten.
/// (The bridge's commit-on-submit half belongs to `conversations.rs`, S4.)
#[test]
fn delivers_fresh_first_turn_on_identical_or_shorter_history() {
    let req = sample_request();
    let delivered = delivered_history(&msgs(&req));

    // The same request again, after its turn: not an extension.
    let same = delivered_history(&msgs(&req));
    assert_eq!(
        choose_branch(&[idle(1, &delivered, 1)], &same),
        BranchChoice::Rewrite { branch: 1 }
    );

    // A shorter (different) history sharing the hash.
    let shorter = vec![user("Short")];
    assert_eq!(
        choose_branch(&[idle(1, &delivered, 1)], &shorter),
        BranchChoice::Rewrite { branch: 1 }
    );
    // The rebuild delivers the whole shorter history, system and tools included.
    let shorter_req = json!({"messages": [{"role": "system", "content": "System prompt instructions"}, user("Short")],
        "tools": req["tools"]});
    let tools = ClientTools::from_request(&shorter_req).unwrap();
    let full = render_full(&msgs(&shorter_req), &tools);
    assert!(
        full.contains("System prompt instructions") && full.contains("Short") && full.contains("lookup_fact")
    );
}

/// `it('builds first turn view with system and tools')`.
#[test]
fn builds_first_turn_view_with_system_and_tools() {
    let req = sample_request();
    let messages = msgs(&req);
    assert_eq!(
        choose_branch(&[], &delivered_history(&messages)),
        BranchChoice::New
    );
    assert_eq!(extract_system_prompt(&messages), "System prompt instructions");
    // System messages are excluded from the delivered history.
    assert_eq!(
        delivered_history(&messages),
        vec![user("What is the capital of France?")]
    );

    let tools = ClientTools::from_request(&req).unwrap();
    assert_eq!(tools.offered().len(), 1);
    assert_eq!(tools.offered()[0].name, "lookup_fact");
    let full = render_full(&messages, &tools);
    assert!(
        full.starts_with("[Client system prompt]\nSystem prompt instructions"),
        "{full}"
    );
    assert!(
        full.contains("The client offers the tool `lookup_fact`"),
        "{full}"
    );
    assert!(
        full.ends_with("[Final request]\nWhat is the capital of France?"),
        "{full}"
    );
}

/// `it('detects prefix delta on subsequent turn without rewriting')`.
#[test]
fn detects_prefix_delta_on_subsequent_turn_without_rewriting() {
    let req = sample_request();
    let delivered = delivered_history(&msgs(&req));

    let mut turn2 = msgs(&req);
    turn2.push(
        json!({"role": "assistant", "tool_calls": [{"id": "call_1", "type": "function",
        "function": {"name": "lookup_fact", "arguments": "{\"topic\":\"France\"}"}}]}),
    );
    turn2.push(json!({"role": "tool", "tool_call_id": "call_1", "content": "Paris"}));
    let incoming = delivered_history(&turn2);

    let choice = choose_branch(&[idle(1, &delivered, 1)], &incoming);
    assert_eq!(
        choice,
        BranchChoice::Extend {
            branch: 1,
            delivered: 1
        }
    );
    let new = &incoming[1..];
    assert_eq!(new.len(), 2);
    assert_eq!(new[0]["role"], "assistant");
    assert_eq!(new[1]["role"], "tool");

    // The delta carries no system prompt and no tool offer (both unchanged).
    let delta = render_delta(&turn2, 1, None);
    assert!(!delta.contains("System prompt instructions"), "{delta}");
    assert!(!delta.contains("[Client tools]"), "{delta}");
    assert!(delta.contains("Tool `lookup_fact` returned: Paris"), "{delta}");
}

/// `it('detects history rewrite when old tool results are trimmed')`: the gateway rebuilds a
/// clean context instead of sending stubbed messages on top of the old one.
#[test]
fn detects_history_rewrite_when_old_tool_results_are_trimmed() {
    let call = json!({"role": "assistant", "tool_calls": [{"id": "call_1", "type": "function",
        "function": {"name": "search", "arguments": "{}"}}]});
    let turn1 = vec![
        user("Search something"),
        call.clone(),
        json!({"role": "tool", "tool_call_id": "call_1",
            "content": "Very long result with lots of detailed lines\nLine 2\nLine 3"}),
    ];
    let turn2 = vec![
        user("Search something"),
        call,
        json!({"role": "tool", "tool_call_id": "call_1", "content": "Trimmed result"}),
        user("What next?"),
    ];
    assert!(!message_equals(&turn1[2], &turn2[2]));
    assert_eq!(
        choose_branch(&[idle(1, &turn1, 1)], &turn2),
        BranchChoice::Rewrite { branch: 1 }
    );
    let full = render_full(&turn2, &ClientTools::default());
    assert!(full.contains("Tool `search` returned: Trimmed result"), "{full}");
    assert!(!full.contains("Very long result"), "{full}");
    // The tool result after the last assistant message is part of the final request.
    assert!(
        full.ends_with("[Final request]\nTool `search` returned: Trimmed result\nWhat next?"),
        "{full}"
    );
}

// ----- The bridge's hash, exactly -----

#[test]
fn compute_conversation_id_matches_the_bridge_on_golden_requests() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/keying/bridge_conversation_ids.json");
    let cases: serde_json::Map<String, Value> =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    assert_eq!(cases.len(), 7);
    for (name, case) in &cases {
        assert_eq!(
            compute_conversation_id(&case["request"]),
            case["expected"].as_str().unwrap(),
            "case '{name}'"
        );
    }
}

#[test]
fn extract_rules_follow_the_bridge() {
    let messages = vec![
        json!({"role": "system", "content": "A"}),
        json!({"role": "system", "content": [{"type": "text", "text": "B"}, {"type": "image_url", "image_url": {}}]}),
        json!({"role": "user", "content": [{"type": "text", "text": "one"}, {"type": "text", "text": "two"}]}),
        user("second"),
    ];
    assert_eq!(extract_system_prompt(&messages), "A\n\nB");
    assert_eq!(extract_first_user_message(&messages), "one\n\ntwo");
    assert_eq!(
        extract_first_user_message(&[json!({"role": "user", "content": null})]),
        "\"\""
    );
    assert_eq!(extract_first_user_message(&[json!({"role": "user"})]), "\"\"");
    assert_eq!(extract_first_user_message(&[assistant("x")]), "");
    // max_tokens as JavaScript prints it: 100.0 is "100".
    let a = json!({"messages": [user("x")], "max_tokens": 100});
    let b = json!({"messages": [user("x")], "max_tokens": 100.0});
    assert_eq!(compute_conversation_id(&a), compute_conversation_id(&b));
    // Different runs, different ids.
    let c = json!({"messages": [user("y")], "max_tokens": 100});
    assert_ne!(compute_conversation_id(&a), compute_conversation_id(&c));
    // Tool order doesn't matter (sorted), tool names do.
    let t1 =
        json!({"messages": [user("x")], "tools": [{"function": {"name": "a"}}, {"function": {"name": "b"}}]});
    let t2 =
        json!({"messages": [user("x")], "tools": [{"function": {"name": "b"}}, {"function": {"name": "a"}}]});
    let t3 = json!({"messages": [user("x")], "tools": [{"function": {"name": "a"}}]});
    assert_eq!(compute_conversation_id(&t1), compute_conversation_id(&t2));
    assert_ne!(compute_conversation_id(&t1), compute_conversation_id(&t3));
}

#[test]
fn message_equals_follows_the_bridge() {
    let base = json!({"role": "tool", "tool_call_id": "c1", "content": "x"});
    assert!(message_equals(&base, &base.clone()));
    assert!(!message_equals(
        &base,
        &json!({"role": "user", "tool_call_id": "c1", "content": "x"})
    ));
    assert!(!message_equals(
        &base,
        &json!({"role": "tool", "tool_call_id": "c2", "content": "x"})
    ));
    assert!(!message_equals(
        &base,
        &json!({"role": "tool", "tool_call_id": "c1", "content": "y"})
    ));
    assert!(!message_equals(
        &base,
        &json!({"role": "tool", "tool_call_id": "c1", "content": "x", "name": "n"})
    ));
    // A missing content is "" as JSON (`""`), not the empty string.
    assert!(!message_equals(
        &json!({"role": "assistant"}),
        &json!({"role": "assistant", "content": ""})
    ));
    assert!(message_equals(
        &json!({"role": "assistant"}),
        &json!({"role": "assistant", "content": null})
    ));
    // Parts compare as JSON.
    let parts = json!({"role": "user", "content": [{"type": "text", "text": "a"}]});
    assert!(message_equals(&parts, &parts.clone()));
    assert!(!message_equals(&parts, &user("a")));
    // tool_calls: a missing list is [].
    let calls = json!({"role": "assistant", "tool_calls": [{"id": "1", "function": {"name": "f", "arguments": "{}"}}]});
    assert!(!message_equals(&calls, &json!({"role": "assistant"})));
    assert!(message_equals(
        &json!({"role": "assistant", "tool_calls": []}),
        &json!({"role": "assistant"})
    ));
}

// ----- Keys and path ids -----

#[test]
fn the_same_history_gives_the_same_key_and_two_profiles_two_keys() {
    let req = sample_request();
    let h = HeaderMap::new();
    let a = conversation_key("zephium", &ConversationKeyMode::Hash, &req, &h).unwrap();
    let b = conversation_key("zephium", &ConversationKeyMode::Hash, &req.clone(), &h).unwrap();
    assert_eq!(a, b);
    assert_eq!(a.key, compute_conversation_id(&req));

    let other = conversation_key("cli", &ConversationKeyMode::Hash, &req, &h).unwrap();
    assert_eq!(other.key, a.key, "the same hash");
    assert_ne!(other, a, "but two conversations");
    assert_ne!(path_id(&other), path_id(&a));
}

#[test]
fn header_and_user_field_keys() {
    let req = json!({"messages": [user("hi")], "user": "alice"});
    let mode = ConversationKeyMode::Header("x-conversation-id".into());

    // Missing or empty header: the hash.
    let none = conversation_key("p", &mode, &req, &HeaderMap::new()).unwrap();
    assert_eq!(none.key, compute_conversation_id(&req));
    let mut empty = HeaderMap::new();
    empty.insert("x-conversation-id", HeaderValue::from_static(""));
    assert_eq!(conversation_key("p", &mode, &req, &empty).unwrap().key, none.key);

    // Present: its value; the same value in two profiles gives two keys.
    let mut h = HeaderMap::new();
    h.insert("x-conversation-id", HeaderValue::from_static("run-42"));
    let k = conversation_key("p", &mode, &req, &h).unwrap();
    assert_eq!(k.key, "header:run-42");
    assert_ne!(conversation_key("q", &mode, &req, &h).unwrap(), k);
    // A header value never collides with a hash key.
    let mut spoof = HeaderMap::new();
    spoof.insert("x-conversation-id", HeaderValue::from_str(&none.key).unwrap());
    assert_ne!(conversation_key("p", &mode, &req, &spoof).unwrap(), none);

    // 256 bytes is fine, 257 is refused.
    let mut long = HeaderMap::new();
    long.insert(
        "x-conversation-id",
        HeaderValue::from_str(&"a".repeat(256)).unwrap(),
    );
    assert!(conversation_key("p", &mode, &req, &long).is_ok());
    long.insert(
        "x-conversation-id",
        HeaderValue::from_str(&"a".repeat(257)).unwrap(),
    );
    assert!(matches!(
        conversation_key("p", &mode, &req, &long),
        Err(KeyError::TooLong { .. })
    ));
    // Not visible ASCII.
    let mut bin = HeaderMap::new();
    bin.insert("x-conversation-id", HeaderValue::from_bytes(b"caf\xe9").unwrap());
    assert!(matches!(
        conversation_key("p", &mode, &req, &bin),
        Err(KeyError::NotText(_))
    ));

    // user-field: the request's `user`, else the hash.
    let u = conversation_key("p", &ConversationKeyMode::UserField, &req, &HeaderMap::new()).unwrap();
    assert_eq!(u.key, "user:alice");
    let no_user = json!({"messages": [user("hi")]});
    let fallback =
        conversation_key("p", &ConversationKeyMode::UserField, &no_user, &HeaderMap::new()).unwrap();
    assert_eq!(fallback.key, compute_conversation_id(&no_user));
    let long_user = json!({"messages": [user("hi")], "user": "u".repeat(257)});
    assert!(
        conversation_key(
            "p",
            &ConversationKeyMode::UserField,
            &long_user,
            &HeaderMap::new()
        )
        .is_err()
    );
}

#[test]
fn path_id_never_carries_client_text() {
    for value in [
        "..",
        "../../etc",
        "a/b",
        "a\\b",
        "C:\\x",
        "..\\..\\Windows",
        "con",
        "x:$DATA",
    ] {
        let key = ConversationKey {
            profile: "zephium".into(),
            key: format!("header:{value}"),
        };
        let id = path_id(&key);
        assert_eq!(id.len(), 16, "{value}");
        assert!(
            id.chars()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()),
            "{value}: {id}"
        );
    }
    // Stable, and the profile is part of it (with a separator: "ab"+"c" ≠ "a"+"bc").
    let k = |p: &str, key: &str| {
        path_id(&ConversationKey {
            profile: p.into(),
            key: key.into(),
        })
    };
    assert_eq!(k("p", "x"), k("p", "x"));
    assert_ne!(k("ab", "c"), k("a", "bc"));
    // hex(sha256("p\0x"))[..16], computed independently with Python's hashlib.
    assert_eq!(k("p", "x"), "89a1db2113864175");
}

// ----- Branch choice -----

#[test]
fn branch_choice_extend_rewrite_new_and_busy() {
    let a1 = vec![user("first"), assistant("A1"), user("A2")];
    let b1 = vec![user("first"), assistant("B1"), user("B2")];
    let a2 = {
        let mut v = a1.clone();
        v.extend([assistant("A3"), user("A4")]);
        v
    };

    // Extend: the request continues branch 1.
    assert_eq!(
        choose_branch(&[idle(1, &a1, 1), idle(2, &b1, 2)], &a2),
        BranchChoice::Extend {
            branch: 1,
            delivered: 3
        }
    );
    // Two branches alternating each extend their own.
    let mut b2 = b1.clone();
    b2.extend([assistant("B3"), user("B4")]);
    assert_eq!(
        choose_branch(&[idle(1, &a2, 3), idle(2, &b1, 2)], &b2),
        BranchChoice::Extend {
            branch: 2,
            delivered: 3
        }
    );
    // The longest extended history wins.
    let first = vec![user("first")];
    assert_eq!(
        choose_branch(&[idle(1, &first, 5), idle(2, &a1, 1)], &a2),
        BranchChoice::Extend {
            branch: 2,
            delivered: 3
        }
    );

    // Rewrite: extends none; an Idle branch rebuilds. Among several, the one sharing the longest
    // prefix, then the least recently used.
    let edited_a = vec![
        user("first"),
        assistant("A1"),
        user("A2 edited"),
        assistant("x"),
        user("y"),
    ];
    assert_eq!(
        choose_branch(&[idle(1, &a1, 9), idle(2, &b1, 1)], &edited_a),
        BranchChoice::Rewrite { branch: 1 },
        "a run whose history was edited rebuilds its own branch"
    );
    let unrelated = vec![user("other")];
    assert_eq!(
        choose_branch(&[idle(1, &a1, 9), idle(2, &b1, 1)], &unrelated),
        BranchChoice::Rewrite { branch: 2 },
        "equal prefixes: the least recently used"
    );
    // A Busy branch is never rewritten.
    assert_eq!(
        choose_branch(&[busy(1, &a1, 1), idle(2, &b1, 9)], &unrelated),
        BranchChoice::Rewrite { branch: 2 }
    );

    // New: extends none and every branch is Busy.
    assert_eq!(choose_branch(&[busy(1, &a1, 1)], &b1), BranchChoice::New);
    let h3 = vec![user("3")];
    let h4 = vec![user("4")];
    assert_eq!(
        choose_branch(&[busy(1, &a1, 1), busy(2, &b1, 2), busy(3, &h3, 3)], &unrelated),
        BranchChoice::New
    );
    // The 5th with all 4 Busy: conversation_busy.
    let four = [busy(1, &a1, 1), busy(2, &b1, 2), busy(3, &h3, 3), busy(4, &h4, 4)];
    assert_eq!(four.len(), MAX_BRANCHES);
    assert_eq!(choose_branch(&four, &unrelated), BranchChoice::Busy);
    // … but a strict extension of a Busy branch still queues, and a retry still retries.
    assert_eq!(choose_branch(&four, &a2), BranchChoice::Queue { branch: 1 });
    assert_eq!(choose_branch(&four, &b1), BranchChoice::Retry { branch: 2 });
}

#[test]
fn busy_branch_retry_queue_or_fork() {
    let in_flight = vec![user("first"), assistant("r1"), user("q2")];
    // The same history again: a client retry.
    assert_eq!(
        choose_branch(&[busy(1, &in_flight, 1)], &in_flight.clone()),
        BranchChoice::Retry { branch: 1 }
    );
    // A strict extension of the turn in flight: queued behind it.
    let mut longer = in_flight.clone();
    longer.extend([assistant("r2"), user("q3")]);
    assert_eq!(
        choose_branch(&[busy(1, &in_flight, 1)], &longer),
        BranchChoice::Queue { branch: 1 }
    );
    // Anything else: a different run that hashed the same forks a new branch.
    let other = vec![user("first"), assistant("other"), user("q2")];
    assert_eq!(
        choose_branch(&[busy(1, &in_flight, 1)], &other),
        BranchChoice::New
    );
    // A shorter history (a prefix of the one in flight) is not a retry either.
    assert_eq!(
        choose_branch(&[busy(1, &in_flight, 1)], &in_flight[..1]),
        BranchChoice::New
    );
}

#[test]
fn extract_system_prompt_extracts_developer_role() {
    let messages = vec![
        json!({"role": "developer", "content": "Developer instructions"}),
        json!({"role": "user", "content": "Hello"}),
    ];
    assert_eq!(extract_system_prompt(&messages), "Developer instructions");

    // Both system and developer combined
    let mixed = vec![
        json!({"role": "system", "content": "System prompt"}),
        json!({"role": "developer", "content": "Developer prompt"}),
        json!({"role": "user", "content": "Question"}),
    ];
    assert_eq!(extract_system_prompt(&mixed), "System prompt\n\nDeveloper prompt");
}

#[test]
fn delivered_history_omits_developer_role() {
    let messages = vec![
        json!({"role": "developer", "content": "Developer instructions"}),
        json!({"role": "user", "content": "Hello"}),
        json!({"role": "assistant", "content": "Hi there"}),
    ];
    let delivered = delivered_history(&messages);
    assert_eq!(delivered.len(), 2);
    assert_eq!(delivered[0]["role"], "user");
    assert_eq!(delivered[1]["role"], "assistant");
}

#[test]
fn conversation_id_consistent_between_system_and_developer_role() {
    let req_system = json!({
        "model": "claude-code-bridge",
        "messages": [
            {"role": "system", "content": "Instruction text"},
            {"role": "user", "content": "What is the capital of France?"}
        ],
        "tools": [{"type": "function", "function": {
            "name": "lookup_fact", "description": "Lookup a fact", "parameters": {"type": "object"}}}],
        "tool_choice": "auto",
        "parallel_tool_calls": true,
        "max_tokens": 4096
    });

    let req_developer = json!({
        "model": "claude-code-bridge",
        "messages": [
            {"role": "developer", "content": "Instruction text"},
            {"role": "user", "content": "What is the capital of France?"}
        ],
        "tools": [{"type": "function", "function": {
            "name": "lookup_fact", "description": "Lookup a fact", "parameters": {"type": "object"}}}],
        "tool_choice": "auto",
        "parallel_tool_calls": true,
        "max_tokens": 4096
    });

    let id_system = compute_conversation_id(&req_system);
    let id_developer = compute_conversation_id(&req_developer);
    assert_eq!(id_system, id_developer);
}
