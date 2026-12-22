//! Port of zephium-bridge `test/sse.test.ts` (all 8 cases).

use gateway::api::sse::{
    KEEPALIVE_COMMENT, SseAnswerPayload, ToolCallInput, chunk_text, estimate_tokens, format_sse_data,
    format_sse_data_str, format_sse_error, generate_answer_events,
};

#[test]
fn test_chunks_text_into_specified_size() {
    let text = "abcdefghij";
    let chunks = chunk_text(text, 3);
    assert_eq!(chunks, vec!["abc", "def", "ghi", "j"]);
}

#[test]
fn test_never_splits_surrogate_pairs_and_respects_utf8_byte_limit_h2_regression() {
    // 4095 ASCII 'a' + '😀' (4 bytes) + 'tail'
    let text = format!("{}😀tail", "a".repeat(4095));
    let chunks = chunk_text(&text, 4096);

    // First chunk must not include half of the emoji
    assert_eq!(chunks[0], "a".repeat(4095));
    assert!(chunks[0].len() <= 4096);

    // Second chunk must start with the full emoji
    assert!(chunks[1].starts_with('😀'));
    assert_eq!(chunks.concat(), text);
}

#[test]
fn test_handles_empty_text_chunking() {
    let empty: Vec<String> = chunk_text("", 10);
    assert!(empty.is_empty());
}

#[test]
fn test_estimates_tokens_ceil_chars_div_4() {
    assert_eq!(estimate_tokens(0), 1);
    assert_eq!(estimate_tokens(1), 1);
    assert_eq!(estimate_tokens(4), 1);
    assert_eq!(estimate_tokens(5), 2);
    assert_eq!(estimate_tokens(100), 25);
}

#[test]
fn test_formats_sse_data_and_error_correctly() {
    assert_eq!(format_sse_data_str("test"), "data: test\n\n");
    assert_eq!(
        format_sse_data(&serde_json::json!({ "a": 1 })),
        "data: {\"a\":1}\n\n"
    );
    assert_eq!(
        format_sse_error("err_code", "msg"),
        "data: {\"error\":{\"code\":\"err_code\",\"message\":\"msg\"}}\n\n"
    );
}

#[test]
fn test_keepalive_comment_matches_exact_text_and_does_not_start_with_zephium() {
    assert_eq!(KEEPALIVE_COMMENT, ": keepalive\n\n");
    assert!(!KEEPALIVE_COMMENT.to_lowercase().contains("zephium"));
    assert!(KEEPALIVE_COMMENT.starts_with(": keepalive"));
}

#[test]
fn test_generates_text_only_answer_events_with_finish_reason_stop_and_done() {
    let events = generate_answer_events(SseAnswerPayload {
        text: Some("Hello, world!".to_string()),
        model: Some("test-model".to_string()),
        ..Default::default()
    });

    assert_eq!(events.len(), 5);
    // 1. role chunk
    assert!(events[0].contains("\"role\":\"assistant\""));
    // 2. content chunk
    assert!(events[1].contains("\"content\":\"Hello, world!\""));
    // 3. finish_reason chunk
    assert!(events[2].contains("\"finish_reason\":\"stop\""));
    // 4. usage chunk
    assert!(events[3].contains("\"usage\""));
    assert!(events[3].contains("\"completion_tokens\""));
    // 5. done
    assert_eq!(events[4], "data: [DONE]\n\n");
}

#[test]
fn test_generates_tool_calls_answer_events_with_finish_reason_tool_calls() {
    let events = generate_answer_events(SseAnswerPayload {
        tool_calls: Some(vec![ToolCallInput {
            name: "get_weather".to_string(),
            arguments: serde_json::json!({ "city": "Tokyo" }),
            ..Default::default()
        }]),
        ..Default::default()
    });

    let finish_event = events
        .iter()
        .find(|e| e.contains("\"finish_reason\":\"tool_calls\""));
    assert!(finish_event.is_some());

    let tool_call_event = events.iter().find(|e| e.contains("get_weather"));
    assert!(tool_call_event.is_some());
    let tool_call_str = tool_call_event.unwrap();
    assert!(tool_call_str.contains("\"name\":\"get_weather\""));
    assert!(tool_call_str.contains("Tokyo"));
}
