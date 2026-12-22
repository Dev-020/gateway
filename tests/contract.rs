//! Port of zephium-bridge `test/contract.test.ts` (all 13 cases).

mod support;

use gateway::api::sse::{
    SseAnswerPayload, ToolCallInput, format_timeout_error_events, generate_answer_events,
};
use support::zephium_decoder::{ChatDecoderPort, SseFramerPort, decode_sse_stream};

#[test]
fn test_decodes_text_only_answer_with_finish_reason_stop_and_ignores_keepalive_comments() {
    let events = generate_answer_events(SseAnswerPayload {
        text: Some("Hello, this is a response from the bridge.".to_string()),
        prompt_tokens: Some(42),
        ..Default::default()
    });

    // Insert keepalives
    let stream = format!(
        ": keepalive\n\n{}{}: keepalive\n\n{}{}{}{}",
        events[0],
        events[1],
        events[2],
        events[3],
        events[4],
        events.get(5).map(|s| s.as_str()).unwrap_or("")
    );

    let decoded = decode_sse_stream(&stream).expect("stream decoding failed");
    assert_eq!(decoded.text, "Hello, this is a response from the bridge.");
    assert!(decoded.calls.is_empty());
    assert_eq!(decoded.finish, "stop");
    assert_eq!(decoded.usage.prompt_tokens, 42);
    assert!(decoded.usage.completion_tokens > 0);
}

#[test]
fn test_decodes_single_call_answer_with_finish_reason_tool_calls() {
    let events = generate_answer_events(SseAnswerPayload {
        tool_calls: Some(vec![ToolCallInput {
            name: "web_search".to_string(),
            arguments: serde_json::json!({ "query": "vitest documentation" }),
            ..Default::default()
        }]),
        prompt_tokens: Some(10),
        ..Default::default()
    });

    let stream = events.concat();
    let decoded = decode_sse_stream(&stream).expect("stream decoding failed");

    assert_eq!(decoded.text, "");
    assert_eq!(decoded.calls.len(), 1);
    assert_eq!(decoded.calls[0].name, "web_search");
    let parsed_args: serde_json::Value =
        serde_json::from_str(&decoded.calls[0].arguments).expect("parse arguments JSON");
    assert_eq!(
        parsed_args,
        serde_json::json!({ "query": "vitest documentation" })
    );
    assert_eq!(decoded.finish, "tool_calls");
}

#[test]
fn test_decodes_parallel_call_answer_with_merged_arguments_and_multiple_tools() {
    let events = generate_answer_events(SseAnswerPayload {
        tool_calls: Some(vec![
            ToolCallInput {
                index: Some(0),
                id: Some("call_0".to_string()),
                name: "read_file".to_string(),
                arguments: serde_json::json!({ "path": "src/config.ts" }),
            },
            ToolCallInput {
                index: Some(1),
                id: Some("call_1".to_string()),
                name: "git_status".to_string(),
                arguments: serde_json::json!({}),
            },
        ]),
        prompt_tokens: Some(25),
        ..Default::default()
    });

    let stream = events.concat();
    let decoded = decode_sse_stream(&stream).expect("stream decoding failed");

    assert_eq!(decoded.calls.len(), 2);
    assert_eq!(decoded.calls[0].name, "read_file");
    let parsed_args0: serde_json::Value =
        serde_json::from_str(&decoded.calls[0].arguments).expect("parse arguments 0");
    assert_eq!(parsed_args0, serde_json::json!({ "path": "src/config.ts" }));

    assert_eq!(decoded.calls[1].name, "git_status");
    let parsed_args1: serde_json::Value =
        serde_json::from_str(&decoded.calls[1].arguments).expect("parse arguments 1");
    assert_eq!(parsed_args1, serde_json::json!({}));
    assert_eq!(decoded.finish, "tool_calls");
}

#[test]
fn test_fails_with_stream_error_when_error_chunk_is_encountered() {
    let stream =
        "data: {\"error\":{\"code\":\"timeout\",\"message\":\"agent did not answer\"}}\n\ndata: [DONE]\n\n";
    let res = decode_sse_stream(stream);
    assert!(res.is_err());
    assert!(res.unwrap_err().contains("StreamError: timeout"));
}

#[test]
fn test_fails_with_protocol_error_when_finish_reason_is_missing() {
    let stream = "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"No finish reason\"}}]}\n\ndata: [DONE]\n\n";
    let res = decode_sse_stream(stream);
    assert!(res.is_err());
    assert!(res.unwrap_err().contains("Protocol: finish_reason is required"));
}

#[test]
fn test_fails_when_max_tool_calls_is_exceeded() {
    let mut framer = SseFramerPort::new();
    let mut frames = Vec::new();
    framer.push(
        "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":64,\"function\":{\"name\":\"f\"}}]}}]}\n\n",
        &mut frames,
    );
    let mut decoder = ChatDecoderPort::new();
    let res = decoder.event(&frames[0]);
    assert!(res.is_err());
    assert!(res.unwrap_err().contains("Protocol: MAX_TOOL_CALLS exceeded"));
}

#[test]
fn test_correctly_decodes_text_chunked_at_4096_boundary_with_emoji_without_surrogate_splitting() {
    let text = format!("{}😀tail", "a".repeat(4095));
    let events = generate_answer_events(SseAnswerPayload {
        text: Some(text.clone()),
        ..Default::default()
    });
    let stream = events.concat();
    let decoded = decode_sse_stream(&stream).expect("stream decoding failed");
    assert_eq!(decoded.text, text);
    assert_eq!(decoded.finish, "stop");
}

#[test]
fn test_correctly_decodes_non_ascii_multi_byte_text_across_chunks() {
    let text = "こんにちは世界！".repeat(500);
    let events = generate_answer_events(SseAnswerPayload {
        text: Some(text.clone()),
        ..Default::default()
    });
    let stream = events.concat();
    let decoded = decode_sse_stream(&stream).expect("stream decoding failed");
    assert_eq!(decoded.text, text);
    assert_eq!(decoded.finish, "stop");
}

#[test]
fn test_correctly_decodes_tool_calls_with_arguments_exceeding_4096_bytes() {
    let long_arg = "x".repeat(6000);
    let events = generate_answer_events(SseAnswerPayload {
        tool_calls: Some(vec![ToolCallInput {
            name: "write_file".to_string(),
            arguments: serde_json::json!({ "content": long_arg }),
            ..Default::default()
        }]),
        ..Default::default()
    });
    let stream = events.concat();
    let decoded = decode_sse_stream(&stream).expect("stream decoding failed");
    assert_eq!(decoded.calls.len(), 1);
    assert_eq!(decoded.calls[0].name, "write_file");
    let parsed_args: serde_json::Value =
        serde_json::from_str(&decoded.calls[0].arguments).expect("parse arguments");
    assert_eq!(parsed_args, serde_json::json!({ "content": long_arg }));
    assert_eq!(decoded.finish, "tool_calls");
}

#[test]
fn test_fails_with_stream_error_when_processing_real_write_timeout_error_output() {
    let stream = format_timeout_error_events();
    let res = decode_sse_stream(&stream);
    assert!(res.is_err());
    assert!(res.unwrap_err().contains("StreamError: timeout"));
}

#[test]
fn test_fails_when_an_error_key_is_present_even_if_null() {
    let stream = "data: {\"error\":null}\n\ndata: [DONE]\n\n";
    let res = decode_sse_stream(stream);
    assert!(res.is_err());
    assert!(res.unwrap_err().contains("StreamError: unknown_error"));
}

#[test]
fn test_rejects_lone_surrogates_in_json_the_way_serde_json_does() {
    let stream =
        "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"\\ud83d\"}}]}\n\ndata: [DONE]\n\n";
    let res = decode_sse_stream(stream);
    assert!(res.is_err());
}

#[test]
fn test_falls_back_to_calls_length_when_index_is_negative_or_not_an_unsigned_integer() {
    let stream = concat!(
        "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":-1,\"function\":{\"name\":\"foo\",\"arguments\":\"{}\"}}]}}]}\n\n",
        "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\ndata: [DONE]\n\n"
    );
    let decoded = decode_sse_stream(stream).expect("stream decoding failed");
    assert_eq!(decoded.calls.len(), 1);
    assert_eq!(decoded.calls[0].name, "foo");
}
