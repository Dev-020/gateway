//! The JSON tool-call protocol (`src/toolcall.rs`; plan §4.5; brief #004 decision 11).

use gateway::toolcall::{
    ClientTools, Finished, ParseMode, ReplyParser, ToolCallError, ToolChoice, parse_reply, protocol_prompt,
    render_offer, repair_message,
};
use serde_json::{Value, json};

fn tools_request(choice: Option<Value>) -> Value {
    let mut req = json!({"tools": [
        {"type": "function", "function": {"name": "create_ticket", "description": "Create a ticket",
            "parameters": {"type": "object", "properties": {"title": {"type": "string", "minLength": 1}},
                "required": ["title"], "additionalProperties": false}}},
        {"type": "function", "function": {"name": "list_tickets", "parameters": {"type": "object"}}}
    ]});
    if let Some(c) = choice {
        req["tool_choice"] = c;
    }
    req
}

fn tools(choice: Option<Value>) -> ClientTools {
    ClientTools::from_request(&tools_request(choice)).unwrap()
}

#[test]
fn protocol_prompt_is_the_s2_wording_with_the_agents_own_tools() {
    // The probe prompt, verbatim.
    let s2 = "You answer for a client application.\n\
There are two kinds of tools.\n\
1. YOUR tools (read, grep, find, ls) run on this machine. Use them through native tool calls. They are never written as text.\n\
2. CLIENT tools run in the client app. They exist only when the user's message says 'The client offers the tool <name>'. To call one, your whole reply is one line: {\"tool_calls\":[{\"name\":\"<name>\",\"arguments\":{...}}]}\n\
read, grep, find and ls are never client tools.\n\
If no tool is needed, reply with plain text.";
    assert_eq!(protocol_prompt(&["read", "grep", "find", "ls"]), s2);

    let claude = protocol_prompt(gateway::launch::CLAUDE_READ_ONLY_TOOLS);
    assert!(claude.contains("1. YOUR tools (Read, Glob, Grep, WebSearch, WebFetch) run on this machine."));
    assert!(claude.contains("\nRead, Glob, Grep, WebSearch and WebFetch are never client tools.\n"));

    let none = protocol_prompt(&[]);
    assert!(none.contains("1. YOUR tools: you have none in this session."));
    assert!(!none.contains("never client tools"));
    assert!(none.contains("2. CLIENT tools run in the client app."));
}

#[test]
fn offer_names_each_tool_and_the_choice() {
    let offer = render_offer(&tools(None));
    assert!(offer.starts_with("The client offers the tool `create_ticket`: Create a ticket. Its arguments follow this JSON schema: {"), "{offer}");
    assert!(offer.contains("\nThe client offers the tool `list_tickets`. Its arguments follow this JSON schema: {\"type\":\"object\"}"), "{offer}");
    assert!(
        render_offer(&tools(Some(json!("required"))))
            .ends_with("This reply must call at least one client tool.")
    );
    assert!(
        render_offer(&tools(Some(
            json!({"type": "function", "function": {"name": "list_tickets"}})
        )))
        .ends_with("This reply must call the client tool `list_tickets`.")
    );

    // tool_choice "none" offers none.
    let none = tools(Some(json!("none")));
    assert_eq!(none.choice, ToolChoice::None);
    assert!(none.offered().is_empty());
    assert_eq!(render_offer(&none), "The client offers no tools for this reply.");
    assert_eq!(none.parse_mode(), ParseMode::TextOnly);
    assert_eq!(ClientTools::default().parse_mode(), ParseMode::TextOnly);
    assert_eq!(tools(None).parse_mode(), ParseMode::Auto);
    assert_eq!(tools(Some(json!("required"))).parse_mode(), ParseMode::MustCall);
}

#[test]
fn valid_json_becomes_validated_calls() {
    let t = tools(None);
    let reply = parse_reply(
        r#"{"tool_calls":[{"name":"create_ticket","arguments":{"title":"probe"}}]}"#,
        &t,
    )
    .unwrap();
    assert_eq!(reply.text, None);
    assert_eq!(reply.tool_calls.len(), 1);
    let call = &reply.tool_calls[0];
    assert_eq!(call.name, "create_ticket");
    assert_eq!(call.arguments, json!({"title": "probe"}));
    assert_eq!(call.index, Some(0));
    let id = call.id.as_deref().unwrap();
    assert!(id.starts_with("call_") && id.len() == 29, "{id}");

    // Several calls, arguments as a JSON string, missing arguments, surrounding whitespace.
    let reply = parse_reply(
        "  {\"tool_calls\":[{\"name\":\"create_ticket\",\"arguments\":\"{\\\"title\\\":\\\"a\\\"}\"},{\"name\":\"list_tickets\"}]}\n",
        &t,
    )
    .unwrap();
    assert_eq!(reply.tool_calls.len(), 2);
    assert_eq!(reply.tool_calls[0].arguments, json!({"title": "a"}));
    assert_eq!(reply.tool_calls[1].arguments, json!({}));
    assert_eq!(reply.tool_calls[1].index, Some(1));
    assert_ne!(reply.tool_calls[0].id, reply.tool_calls[1].id, "unique ids");
}

#[test]
fn text_and_tool_calls_together() {
    let reply = parse_reply(
        r#"{"text":"Creating it now.","tool_calls":[{"name":"create_ticket","arguments":{"title":"x"}}]}"#,
        &tools(None),
    )
    .unwrap();
    assert_eq!(reply.text.as_deref(), Some("Creating it now."));
    assert_eq!(reply.tool_calls.len(), 1);

    let text_only = parse_reply(r#"{"text":"No tool needed."}"#, &tools(None)).unwrap();
    assert_eq!(text_only.text.as_deref(), Some("No tool needed."));
    assert!(text_only.tool_calls.is_empty());

    // JSON with neither key is the agent answering in JSON: plain text.
    let json_answer = parse_reply(r#"{"answer": 42}"#, &tools(None)).unwrap();
    assert_eq!(json_answer.text.as_deref(), Some(r#"{"answer": 42}"#));
}

/// A predicate on the error a held reply must give.
type ErrorCheck = fn(&ToolCallError) -> bool;

#[test]
fn invalid_replies_need_a_repair() {
    let t = tools(None);
    let cases: Vec<(&str, ErrorCheck)> = vec![
        (
            r#"{"tool_calls":[{"name":"delete_everything","arguments":{}}]}"#,
            |e| matches!(e, ToolCallError::UnknownTool(n) if n == "delete_everything"),
        ),
        (
            r#"{"tool_calls":[{"name":"create_ticket","arguments":{}}]}"#,
            |e| matches!(e, ToolCallError::BadArguments { .. }),
        ),
        (
            r#"{"tool_calls":[{"name":"create_ticket","arguments":{"title":7}}]}"#,
            |e| matches!(e, ToolCallError::BadArguments { .. }),
        ),
        (
            r#"{"tool_calls":[{"name":"create_ticket","arguments":"not json"}]}"#,
            |e| matches!(e, ToolCallError::BadArguments { .. }),
        ),
        (r#"{"tool_calls":{"name":"create_ticket"}}"#, |e| {
            matches!(e, ToolCallError::BadShape(_))
        }),
        (r#"{"tool_calls":[{"arguments":{}}]}"#, |e| {
            matches!(e, ToolCallError::BadShape(_))
        }),
        (r#"{"text": 5}"#, |e| matches!(e, ToolCallError::BadShape(_))),
        (r#"{"tool_calls":[{"name":"create_ticket""#, |e| {
            matches!(e, ToolCallError::NotJson(_))
        }),
        (r#"{"tool_calls":[]} and then some text"#, |e| {
            matches!(e, ToolCallError::NotJson(_))
        }),
        ("{not json at all", |e| matches!(e, ToolCallError::NotJson(_))),
    ];
    for (held, check) in cases {
        let err = parse_reply(held, &t).expect_err(held);
        assert!(check(&err), "{held}: {err:?}");
        let repair = repair_message(&err);
        assert!(
            repair.contains(&err.to_string()),
            "the repair turn carries the error: {repair}"
        );
    }
}

#[test]
fn a_schema_failure_message_names_the_problem() {
    let err = parse_reply(
        r#"{"tool_calls":[{"name":"create_ticket","arguments":{"title":"x","extra":1}}]}"#,
        &tools(None),
    )
    .unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.starts_with("the arguments of 'create_ticket' don't match its schema: "),
        "{msg}"
    );
    assert!(msg.contains("extra"), "the failing property is named: {msg}");

    let err = parse_reply(
        r#"{"tool_calls":[{"name":"create_ticket","arguments":{}}]}"#,
        &tools(None),
    )
    .unwrap_err();
    assert!(err.to_string().contains("title"), "{err}");
}

#[test]
fn required_and_named_tool_choice() {
    let required = tools(Some(json!("required")));
    assert!(
        parse_reply(
            r#"{"tool_calls":[{"name":"list_tickets","arguments":{}}]}"#,
            &required
        )
        .is_ok()
    );
    assert_eq!(
        parse_reply(r#"{"text":"just text"}"#, &required).unwrap_err(),
        ToolCallError::CallRequired
    );
    assert_eq!(
        parse_reply(r#"{"tool_calls":[]}"#, &required).unwrap_err(),
        ToolCallError::CallRequired
    );
    assert_eq!(
        parse_reply("plain text", &required).unwrap_err(),
        ToolCallError::CallRequired
    );

    let named = tools(Some(
        json!({"type": "function", "function": {"name": "create_ticket"}}),
    ));
    assert_eq!(named.choice, ToolChoice::Named("create_ticket".into()));
    assert_eq!(
        parse_reply(
            r#"{"tool_calls":[{"name":"list_tickets","arguments":{}}]}"#,
            &named
        )
        .unwrap_err(),
        ToolCallError::NamedToolMissing("create_ticket".into())
    );
    assert!(
        parse_reply(
            r#"{"tool_calls":[{"name":"create_ticket","arguments":{"title":"t"}}]}"#,
            &named
        )
        .is_ok()
    );

    // auto: text alone is fine.
    assert!(parse_reply(r#"{"text":"fine"}"#, &tools(None)).is_ok());
}

#[test]
fn invalid_requests() {
    for bad in [json!("sometimes"), json!(3), json!({"type": "function"})] {
        assert!(
            matches!(
                ClientTools::from_request(&tools_request(Some(bad.clone()))),
                Err(ToolCallError::InvalidChoice(_))
            ),
            "{bad}"
        );
    }
    let not_offered = json!({"type": "function", "function": {"name": "nope"}});
    assert!(matches!(
        ClientTools::from_request(&tools_request(Some(not_offered))),
        Err(ToolCallError::InvalidChoice(_))
    ));
    let bad_schema = json!({"tools": [{"function": {"name": "t", "parameters": {"type": "no-such-type"}}}]});
    assert!(matches!(
        ClientTools::from_request(&bad_schema),
        Err(ToolCallError::InvalidSchema { .. })
    ));
}

/// Remote and file `$ref`s are never resolved: the schema is refused, without a panic or a
/// network call, also inside the async runtime.
#[test]
fn remote_refs_are_never_resolved() {
    for target in [
        "https://example.com/schema.json",
        "http://127.0.0.1:9/x.json",
        "file:///C:/Windows/win.ini",
    ] {
        let req = json!({"tools": [{"function": {"name": "t", "parameters": {"$ref": target}}}]});
        assert!(
            matches!(
                ClientTools::from_request(&req),
                Err(ToolCallError::InvalidSchema { .. })
            ),
            "{target}"
        );
    }
}

#[tokio::test]
async fn remote_refs_are_never_resolved_inside_the_runtime() {
    let req =
        json!({"tools": [{"function": {"name": "t", "parameters": {"$ref": "https://example.com/s.json"}}}]});
    assert!(matches!(
        ClientTools::from_request(&req),
        Err(ToolCallError::InvalidSchema { .. })
    ));
}

#[test]
fn plain_text_streams_from_its_first_character() {
    let mut p = ReplyParser::new(ParseMode::Auto);
    assert_eq!(p.push("H"), "H");
    assert!(!p.is_holding());
    assert_eq!(p.push("ello {"), "ello {");
    assert_eq!(p.finish(), (String::new(), Finished::Streamed));

    // Leading whitespace is held only until the first real character.
    let mut p = ReplyParser::new(ParseMode::Auto);
    assert_eq!(p.push("  \n"), "");
    assert!(p.is_holding());
    assert_eq!(p.push("Hi"), "  \nHi");
    assert_eq!(p.push(" there"), " there");

    // A reply of only whitespace comes out at the end as text.
    let mut p = ReplyParser::new(ParseMode::Auto);
    assert_eq!(p.push(" "), "");
    assert_eq!(p.finish(), (" ".to_string(), Finished::Streamed));
}

#[test]
fn a_possible_json_reply_is_held_whole() {
    let mut p = ReplyParser::new(ParseMode::Auto);
    assert_eq!(p.push(" {\"tool_"), "");
    assert!(p.is_holding(), "keepalives continue while held");
    assert_eq!(p.push("calls\":[]}"), "");
    let (now, finished) = p.finish();
    assert_eq!(now, "");
    assert_eq!(finished, Finished::Held(" {\"tool_calls\":[]}".to_string()));

    // No client tools: even a `{` streams at once.
    let mut p = ReplyParser::new(ParseMode::TextOnly);
    assert_eq!(p.push("{\"a\":1}"), "{\"a\":1}");
    assert!(!p.is_holding());

    // A required call: plain text is held too (it needs a repair).
    let mut p = ReplyParser::new(ParseMode::MustCall);
    assert_eq!(p.push("Sure, "), "");
    assert_eq!(p.push("done."), "");
    let (_, finished) = p.finish();
    assert_eq!(finished, Finished::Held("Sure, done.".to_string()));
    assert_eq!(
        parse_reply("Sure, done.", &tools(Some(json!("required")))).unwrap_err(),
        ToolCallError::CallRequired
    );
}
