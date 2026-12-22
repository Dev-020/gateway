//! History rendering and the rebuild choice (`src/handoff.rs`; plan §4.3, Q2, Q10; brief #004
//! decision 10, with K = min(KEEP_EXCHANGES = 6, the largest that fits), the user's answer of
//! 2026-11-07).

use gateway::handoff::{
    BUDGET_PERCENT, FULL_IF_SAVING_BELOW, KEEP_EXCHANGES, Rebuild, budget_tokens, estimate_tokens, rebuild,
    render_delta, render_focused, render_full, system_text,
};
use gateway::toolcall::ClientTools;
use serde_json::{Value, json};

fn user(t: &str) -> Value {
    json!({"role": "user", "content": t})
}
fn assistant(t: &str) -> Value {
    json!({"role": "assistant", "content": t})
}
fn system(t: &str) -> Value {
    json!({"role": "system", "content": t})
}

/// A system message, `n` exchanges (`q{i}` and `a{i}`, each padded to `size` characters) and a
/// final user request.
fn transcript(n: usize, size: usize) -> Vec<Value> {
    let pad = |s: String| format!("{s}{}", "x".repeat(size.saturating_sub(s.len())));
    let mut m = vec![system("Be concise.")];
    for i in 0..n {
        m.push(user(&pad(format!("q{i} "))));
        m.push(assistant(&pad(format!("a{i} "))));
    }
    m.push(user("final question"));
    m
}

const BIG: usize = 1_000_000;

fn none() -> ClientTools {
    ClientTools::default()
}

#[test]
fn constants_and_estimates() {
    assert_eq!(BUDGET_PERCENT, 40);
    assert_eq!(FULL_IF_SAVING_BELOW, 0.25);
    assert_eq!(KEEP_EXCHANGES, 6);
    assert_eq!(budget_tokens(128_000), 51_200);
    assert_eq!(budget_tokens(200_000), 80_000);
    assert_eq!(estimate_tokens(""), 0);
    assert_eq!(estimate_tokens("abcd"), 1);
    assert_eq!(estimate_tokens("abcde"), 2);
    assert_eq!(estimate_tokens("日本語ab"), 2, "characters, not bytes");
}

#[test]
fn full_render_has_t1_shape_with_the_client_system_message_on_top() {
    let messages = vec![
        system("You are Zephium's Work assistant. Be concise."),
        user("Hi, who are you?"),
        assistant("I'm the Work assistant."),
        user("List the open tickets."),
        json!({"role": "assistant", "content": null, "tool_calls": [{"id": "call_7", "type": "function",
            "function": {"name": "list_tickets", "arguments": "{}"}}]}),
        json!({"role": "tool", "tool_call_id": "call_7", "content": "[{\"id\":\"TCK-4471\"}]"}),
        assistant("There is one open ticket: TCK-4471."),
        json!({"role": "user", "content": [{"type": "text", "text": "What is in this picture?"},
            {"type": "image_url", "image_url": {"url": "data:image/png;base64,AAAA"}}]}),
    ];
    let request = json!({"messages": messages, "tools": [{"type": "function", "function": {
        "name": "create_ticket", "description": "Create a ticket",
        "parameters": {"type": "object", "properties": {"title": {"type": "string"}}}}}]});
    let tools = ClientTools::from_request(&request).unwrap();
    let full = render_full(&messages, &tools);

    let expected = "[Client system prompt]\nYou are Zephium's Work assistant. Be concise.\n\n\
[Client tools]\nThe client offers the tool `create_ticket`: Create a ticket. Its arguments follow this JSON schema: \
{\"properties\":{\"title\":{\"type\":\"string\"}},\"type\":\"object\"}\n\n\
[Conversation so far]\n\
User: Hi, who are you?\n\
Assistant: I'm the Work assistant.\n\
User: List the open tickets.\n\
Assistant: {\"tool_calls\":[{\"name\":\"list_tickets\",\"arguments\":{}}]}\n\
Tool `list_tickets` returned: [{\"id\":\"TCK-4471\"}]\n\
Assistant: There is one open ticket: TCK-4471.\n\n\
[Final request]\nWhat is in this picture?\n[image]";
    assert_eq!(full, expected);
}

#[test]
fn render_delta_sends_only_new_messages_and_tools_when_they_changed() {
    let mut messages = transcript(1, 0);
    messages.insert(
        messages.len() - 1,
        json!({"role": "assistant", "tool_calls": [{"id": "c1",
        "function": {"name": "lookup", "arguments": "{\"q\":1}"}}]}),
    );
    messages.insert(
        messages.len() - 1,
        json!({"role": "tool", "tool_call_id": "c1", "content": "42"}),
    );
    // Delivered: q0, a0, the call (3 non-system messages); new: the result and the question.
    assert_eq!(
        render_delta(&messages, 3, None),
        "Tool `lookup` returned: 42\nfinal question"
    );

    // A single new user message is plain text (T5).
    assert_eq!(render_delta(&transcript(1, 0), 2, None), "final question");

    // Changed tools go on top; tool_choice "none" says no tools are offered.
    let req = json!({"tools": [{"function": {"name": "t1"}}]});
    let with = render_delta(
        &transcript(1, 0),
        2,
        Some(&ClientTools::from_request(&req).unwrap()),
    );
    assert!(
        with.starts_with("[Client tools]\nThe client offers the tool `t1`"),
        "{with}"
    );
    assert!(with.ends_with("\n\nfinal question"), "{with}");
    let none_req = json!({"tools": [{"function": {"name": "t1"}}], "tool_choice": "none"});
    let without = render_delta(
        &transcript(1, 0),
        2,
        Some(&ClientTools::from_request(&none_req).unwrap()),
    );
    assert!(
        without.starts_with("[Client tools]\nThe client offers no tools for this reply."),
        "{without}"
    );
    // And the system message never reappears in a delta.
    assert!(!with.contains("Be concise."));
}

/// Six or fewer exchanges that fit: focused would keep them all, so it saves nothing → full.
#[test]
fn six_or_fewer_exchanges_that_fit_get_the_full_transcript() {
    for n in [0, 1, 5, 6] {
        let m = transcript(n, 200);
        match rebuild(&m, &none(), BIG) {
            Rebuild::Full(text) => assert_eq!(text, render_full(&m, &none()), "n = {n}"),
            other => panic!("n = {n}: want full, got {other:?}"),
        }
        assert!(
            render_focused(&m, &none(), KEEP_EXCHANGES).is_none(),
            "n = {n}: K = 6 keeps all"
        );
    }
}

/// A long transcript that fits the budget: the focused handoff (last 6 exchanges) saves ≥ 25 %.
#[test]
fn a_long_transcript_that_fits_gets_the_focused_handoff() {
    let m = transcript(20, 200);
    let full = render_full(&m, &none());
    assert!(estimate_tokens(&full) < BIG);
    let Rebuild::Focused {
        text,
        kept_exchanges,
        left_out,
    } = rebuild(&m, &none(), BIG)
    else {
        panic!("want focused");
    };
    assert_eq!((kept_exchanges, left_out), (6, 14));
    assert!(text.starts_with("[Client system prompt]\nBe concise."), "{text}");
    assert!(
        text.contains("[First request]\nq0 "),
        "the first user message is kept"
    );
    assert!(text.contains("(14 earlier exchanges were left out.)"));
    for i in 0..14 {
        assert!(!text.contains(&format!("a{i} ")), "exchange {i} is left out");
    }
    for i in 14..20 {
        assert!(
            text.contains(&format!("User: q{i} ")) && text.contains(&format!("Assistant: a{i} ")),
            "{i}"
        );
    }
    assert!(text.ends_with("[Final request]\nfinal question"));
    assert!(estimate_tokens(&text) < estimate_tokens(&full) * 3 / 4);
}

/// Over the budget: K drops below 6 to the largest that fits, at least 1.
#[test]
fn over_budget_gets_the_focused_handoff_with_k_below_six() {
    let m = transcript(20, 400);
    let k3 = estimate_tokens(&render_focused(&m, &none(), 3).unwrap());
    let k4 = estimate_tokens(&render_focused(&m, &none(), 4).unwrap());
    assert!(k3 < k4);

    // The budget exactly fits K = 3 (the boundary is inclusive), not K = 4.
    let Rebuild::Focused {
        kept_exchanges,
        left_out,
        ..
    } = rebuild(&m, &none(), k3)
    else {
        panic!("want focused");
    };
    assert_eq!((kept_exchanges, left_out), (3, 17));
    // One token less: K = 2.
    let Rebuild::Focused { kept_exchanges, .. } = rebuild(&m, &none(), k3 - 1) else {
        panic!("want focused");
    };
    assert_eq!(kept_exchanges, 2);
    // Nothing fits: still K = 1.
    let Rebuild::Focused { kept_exchanges, .. } = rebuild(&m, &none(), 1) else {
        panic!("want focused");
    };
    assert_eq!(kept_exchanges, 1);

    // Six or fewer exchanges over budget are focused too.
    let short = transcript(4, 400);
    let full_tokens = estimate_tokens(&render_full(&short, &none()));
    assert!(
        matches!(rebuild(&short, &none(), full_tokens), Rebuild::Full(_)),
        "fits exactly: full"
    );
    let Rebuild::Focused { kept_exchanges, .. } = rebuild(&short, &none(), full_tokens - 1) else {
        panic!("one token over: want focused");
    };
    assert!(kept_exchanges < 4);
}

/// The 25 % rule at its boundary: grow the left-out part until focused saves 25 %.
#[test]
fn full_only_while_focused_saves_less_than_25_percent() {
    // 7 exchanges: K = 6 leaves out exchange 0, whose user message stays as the first request, so
    // the saving is exchange 0's assistant reply. Grow it until the saving reaches 25 %.
    let with_reply = |len: usize| {
        let mut m = transcript(7, 100);
        m[2] = assistant(&format!("a0 {}", "y".repeat(len)));
        m
    };
    let saving = |m: &[Value]| {
        let full = estimate_tokens(&render_full(m, &none())) as f64;
        let focused = estimate_tokens(&render_focused(m, &none(), 6).unwrap()) as f64;
        (full - focused) / full
    };
    let mut len = 0;
    while saving(&with_reply(len)) < FULL_IF_SAVING_BELOW {
        len += 1;
        assert!(len < 100_000, "never reached 25 %");
    }
    let below = with_reply(len - 1);
    let at = with_reply(len);
    assert!(saving(&below) < 0.25 && saving(&at) >= 0.25);
    assert!(
        matches!(rebuild(&below, &none(), BIG), Rebuild::Full(_)),
        "saving {} < 25 %: full",
        saving(&below)
    );
    assert!(
        matches!(
            rebuild(&at, &none(), BIG),
            Rebuild::Focused {
                kept_exchanges: 6,
                left_out: 1,
                ..
            }
        ),
        "saving {} ≥ 25 %: focused",
        saving(&at)
    );
    // A small saving but over budget: focused all the same.
    let tokens = estimate_tokens(&render_full(&below, &none()));
    assert!(matches!(
        rebuild(&below, &none(), tokens - 1),
        Rebuild::Focused { .. }
    ));
}

#[test]
fn focused_keeps_the_tool_calls_and_results_still_referenced() {
    let mut m = vec![system("S"), user("start")];
    // Exchange 0 (left out): a list_tickets call and its result; an unrelated call.
    m.push(json!({"role": "assistant", "tool_calls": [{"id": "c_list", "function": {"name": "list_tickets", "arguments": "{}"}}]}));
    m.push(json!({"role": "tool", "tool_call_id": "c_list", "content": "TCK-4471"}));
    m.push(json!({"role": "assistant", "tool_calls": [{"id": "c_other", "function": {"name": "weather", "arguments": "{}"}}]}));
    m.push(json!({"role": "tool", "tool_call_id": "c_other", "content": "sunny"}));
    m.push(assistant("done"));
    // Exchange 1 (left out): a call whose result arrives in a kept exchange (by id).
    m.push(user("next"));
    m.push(json!({"role": "assistant", "tool_calls": [{"id": "c_late", "function": {"name": "slow_job", "arguments": "{\"n\":1}"}}]}));
    for i in 0..7 {
        m.push(user(&format!("q{i}")));
        if i == 2 {
            m.push(json!({"role": "tool", "tool_call_id": "c_late", "content": "job finished"}));
        }
        m.push(assistant(&format!("a{i}")));
    }
    m.push(user("Restate the earlier list_tickets result."));

    let text = render_focused(&m, &none(), 6).unwrap();
    let refs = text
        .split("[Earlier tool calls still referenced]\n")
        .nth(1)
        .and_then(|rest| rest.split("\n\n").next())
        .unwrap_or("");
    assert!(
        refs.contains("{\"tool_calls\":[{\"name\":\"list_tickets\",\"arguments\":{}}]}"),
        "by name: {text}"
    );
    assert!(
        refs.contains("Tool `list_tickets` returned: TCK-4471"),
        "its result: {text}"
    );
    assert!(refs.contains("\"name\":\"slow_job\""), "by tool_call_id: {text}");
    assert!(
        !text.contains("weather") && !text.contains("sunny"),
        "not referenced: {text}"
    );
    assert!(text.contains("[First request]\nstart"));
    assert!(text.contains("(3 earlier exchanges were left out.)"), "{text}");
}

#[test]
fn rebuild_keeps_tools_and_system_in_both_forms() {
    let req = json!({"tools": [{"function": {"name": "create_ticket"}}]});
    let tools = ClientTools::from_request(&req).unwrap();
    for (m, focused) in [(transcript(2, 10), false), (transcript(30, 300), true)] {
        let r = rebuild(&m, &tools, BIG);
        assert_eq!(matches!(r, Rebuild::Focused { .. }), focused);
        assert!(r.text().starts_with("[Client system prompt]\nBe concise.\n\n[Client tools]\nThe client offers the tool `create_ticket`"));
    }
}

#[test]
fn system_text_includes_developer_role() {
    let messages = vec![
        json!({"role": "developer", "content": "Developer instructions"}),
        json!({"role": "user", "content": "Hello"}),
    ];
    assert_eq!(system_text(&messages), "Developer instructions");

    let mixed = vec![
        json!({"role": "system", "content": "System prompt"}),
        json!({"role": "developer", "content": "Developer prompt"}),
    ];
    assert_eq!(system_text(&mixed), "System prompt\n\nDeveloper prompt");
}

#[test]
fn render_full_and_delta_treat_developer_as_system() {
    let dev_msg = json!({"role": "developer", "content": "Developer instructions"});
    let messages = vec![dev_msg, user("Hello"), assistant("Hi"), user("Next question")];
    let full = render_full(&messages, &none());
    assert!(full.starts_with(
        "[Client system prompt]\nDeveloper instructions\n\n[Conversation so far]\nUser: Hello\nAssistant: Hi\n\n[Final request]\nNext question"
    ));

    // render_delta should not include developer message
    let delta = render_delta(&messages, 2, None);
    assert_eq!(delta, "Next question");
}
