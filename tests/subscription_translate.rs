//! Phase S2a tests: pure OpenAI <-> Anthropic wire translation and recorded SSE fixtures.

use std::fs;
use std::path::Path;

use gateway::api::sse::{CHUNK_SIZE_BYTES, MAX_TEXT_BYTES};
use gateway::api::types::{ChunkDelta, ResponseMessage};
use gateway::config::ThinkingOutputMode;
use gateway::subscriptions::anthropic::translate::{
    CLAUDE_CODE_SYSTEM_PREFIX, DEFAULT_MAX_TOKENS, MAX_DEFAULT_MODEL_TOKENS, ModelInfo, SseFrameDecoder,
    StreamTranslator, ToolNames, map_finish_reason, parse_models_response, translate_request,
    translate_response,
};
use serde_json::{Value, json};

fn fixture_str(name: &str) -> String {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("subscriptions")
        .join(name);
    fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()))
}

fn adaptive_model() -> ModelInfo {
    ModelInfo {
        id: "claude-sonnet-5-5".to_string(),
        max_tokens: Some(128_000),
        adaptive: true,
        between_tools: true,
        effort_levels: Vec::new(),
    }
}

fn non_adaptive_model() -> ModelInfo {
    ModelInfo {
        id: "claude-sonnet-4-5-20250929".to_string(),
        max_tokens: Some(64_000),
        adaptive: false,
        between_tools: false,
        effort_levels: Vec::new(),
    }
}

#[test]
fn types_omit_empty_or_none_reasoning_content_byte_for_byte() {
    let delta_none = ChunkDelta {
        role: Some("assistant".to_string()),
        content: Some("hi".to_string()),
        reasoning_content: None,
        tool_calls: None,
    };
    let delta_empty = ChunkDelta {
        reasoning_content: Some(String::new()),
        ..delta_none.clone()
    };
    assert_eq!(
        serde_json::to_string(&delta_none).unwrap(),
        r#"{"role":"assistant","content":"hi"}"#
    );
    assert_eq!(
        serde_json::to_string(&delta_empty).unwrap(),
        serde_json::to_string(&delta_none).unwrap()
    );

    let msg_none = ResponseMessage {
        role: "assistant".to_string(),
        content: Some("hi".to_string()),
        reasoning_content: None,
        tool_calls: None,
    };
    let msg_empty = ResponseMessage {
        reasoning_content: Some(String::new()),
        ..msg_none.clone()
    };
    assert_eq!(
        serde_json::to_string(&msg_none).unwrap(),
        r#"{"role":"assistant","content":"hi"}"#
    );
    assert_eq!(
        serde_json::to_string(&msg_empty).unwrap(),
        serde_json::to_string(&msg_none).unwrap()
    );

    let delta_with = ChunkDelta {
        reasoning_content: Some("pondering".to_string()),
        ..Default::default()
    };
    assert_eq!(
        serde_json::to_string(&delta_with).unwrap(),
        r#"{"reasoning_content":"pondering"}"#
    );
}

#[test]
fn dropped_settings_covers_all_temperature_and_top_p_combinations() {
    let model = adaptive_model();
    let cases: &[(Option<Value>, Option<Value>, &[&str])] = &[
        (None, None, &[]),
        (Some(Value::Null), None, &[]),
        (None, Some(Value::Null), &[]),
        (Some(Value::Null), Some(Value::Null), &[]),
        (Some(json!(0.2)), None, &["temperature"]),
        (Some(json!(0.2)), Some(Value::Null), &["temperature"]),
        (None, Some(json!(0.9)), &["top_p"]),
        (Some(Value::Null), Some(json!(0.9)), &["top_p"]),
        (Some(json!(0.7)), Some(json!(0.95)), &["temperature", "top_p"]),
    ];

    for (temp, top_p, expected) in cases {
        let mut req = json!({
            "model": "anthropic/claude-sonnet-5-5",
            "messages": [{"role": "user", "content": "hi"}],
        });
        let map = req.as_object_mut().unwrap();
        if let Some(t) = temp {
            map.insert("temperature".to_string(), t.clone());
        }
        if let Some(p) = top_p {
            map.insert("top_p".to_string(), p.clone());
        }

        let translated = translate_request(&req, &model, ThinkingOutputMode::Expose).unwrap();
        assert_eq!(
            translated.dropped_settings, *expected,
            "temp={temp:?}, top_p={top_p:?}"
        );
        assert!(translated.body.get("temperature").is_none());
        assert!(translated.body.get("top_p").is_none());
    }
}

#[test]
fn request_system_developer_merge_and_prefix() {
    let model = adaptive_model();
    let req = json!({
        "messages": [
            {"role": "system", "content": "First system"},
            {"role": "developer", "content": [{"type": "text", "text": "Dev rule"}]},
            {"role": "user", "content": "Question"},
            {"role": "system", "content": "Late system"}
        ]
    });
    let translated = translate_request(&req, &model, ThinkingOutputMode::Expose).unwrap();
    assert_eq!(
        translated.body["system"],
        json!([
            {"type": "text", "text": CLAUDE_CODE_SYSTEM_PREFIX},
            {"type": "text", "text": "First system"},
            {"type": "text", "text": "Dev rule"},
            {"type": "text", "text": "Late system"}
        ])
    );
    assert_eq!(
        translated.body["messages"],
        json!([{"role": "user", "content": [{"type": "text", "text": "Question"}]}])
    );
    assert!(!translated.stream);
    assert_eq!(translated.body["stream"], false);
}

#[test]
fn request_images_base64_url_and_invalid_rejected() {
    let model = adaptive_model();
    let req = json!({
        "messages": [{
            "role": "user",
            "content": [
                {"type": "text", "text": "Look at these:"},
                {"type": "image_url", "image_url": {"url": "data:image/png;base64,iVBORw0KGgo="}},
                {"type": "image_url", "image_url": {"url": "https://example.com/cat.jpg"}}
            ]
        }]
    });
    let translated = translate_request(&req, &model, ThinkingOutputMode::Omit).unwrap();
    assert_eq!(
        translated.body["messages"][0]["content"],
        json!([
            {"type": "text", "text": "Look at these:"},
            {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": "iVBORw0KGgo="}},
            {"type": "image", "source": {"type": "url", "url": "https://example.com/cat.jpg"}}
        ])
    );

    let bad_scheme = json!({
        "messages": [{
            "role": "user",
            "content": [{"type": "image_url", "image_url": {"url": "ftp://example.com/a.png"}}]
        }]
    });
    assert!(translate_request(&bad_scheme, &model, ThinkingOutputMode::Expose).is_err());

    let audio = json!({
        "messages": [{
            "role": "user",
            "content": [{"type": "input_audio", "input_audio": {"data": "abc", "format": "wav"}}]
        }]
    });
    let err = translate_request(&audio, &model, ThinkingOutputMode::Expose).unwrap_err();
    assert_eq!(err.code, "unsupported_content");
}

#[test]
fn request_tool_names_canonical_collision_and_round_trip() {
    // All 9 canonical names map case-insensitively and reverse back.
    let names = ToolNames::from_names([
        "read",
        "WRITE",
        "Edit",
        "bash",
        "gReP",
        "glob",
        "askuserquestion",
        "webfetch",
        "websearch",
        "get_weather_custom",
    ]);
    assert_eq!(names.to_anthropic("read"), "Read");
    assert_eq!(names.to_anthropic("WRITE"), "Write");
    assert_eq!(names.to_anthropic("Edit"), "Edit");
    assert_eq!(names.to_anthropic("bash"), "Bash");
    assert_eq!(names.to_anthropic("gReP"), "Grep");
    assert_eq!(names.to_anthropic("glob"), "Glob");
    assert_eq!(names.to_anthropic("askuserquestion"), "AskUserQuestion");
    assert_eq!(names.to_anthropic("webfetch"), "WebFetch");
    assert_eq!(names.to_anthropic("websearch"), "WebSearch");
    assert_eq!(names.to_anthropic("get_weather_custom"), "get_weather_custom");

    assert_eq!(names.to_client("Read"), "read");
    assert_eq!(names.to_client("Write"), "WRITE");
    assert_eq!(names.to_client("Edit"), "Edit");
    assert_eq!(names.to_client("Bash"), "bash");
    assert_eq!(names.to_client("Grep"), "gReP");
    assert_eq!(names.to_client("AskUserQuestion"), "askuserquestion");
    assert_eq!(names.to_client("get_weather_custom"), "get_weather_custom");

    // Collision: `read` and `Read` -> neither is renamed; non-colliding `write` still maps.
    let collided = ToolNames::from_names(["read", "Read", "write"]);
    assert_eq!(collided.to_anthropic("read"), "read");
    assert_eq!(collided.to_anthropic("Read"), "Read");
    assert_eq!(collided.to_client("read"), "read");
    assert_eq!(collided.to_client("Read"), "Read");
    assert_eq!(collided.to_anthropic("write"), "Write");
    assert_eq!(collided.to_client("Write"), "write");

    let collided_upper = ToolNames::from_names(["read", "READ"]);
    assert_eq!(collided_upper.to_anthropic("read"), "read");
    assert_eq!(collided_upper.to_anthropic("READ"), "READ");
}

#[test]
fn request_tools_tool_choice_parallel_and_multi_turn_grouping() {
    let model = adaptive_model();
    let req = json!({
        "messages": [
            {"role": "user", "content": "Read a and b"},
            {
                "role": "assistant",
                "content": [
                    {"type": "thinking", "thinking": "should never replay"},
                    {"type": "redacted_thinking", "data": "secret"},
                    {"type": "text", "text": "Reading both."}
                ],
                "tool_calls": [
                    {
                        "id": "call_1",
                        "type": "function",
                        "function": {"name": "read", "arguments": "{\"file_path\":\"a.txt\"}"}
                    },
                    {
                        "id": "call_2",
                        "type": "function",
                        "function": {"name": "get_weather", "arguments": "{\"city\":\"Tokyo\"}"}
                    }
                ]
            },
            {"role": "tool", "tool_call_id": "call_1", "content": "A"},
            {"role": "tool", "tool_call_id": "call_2", "content": "Sunny"}
        ],
        "tools": [
            {
                "type": "function",
                "function": {
                    "name": "read",
                    "description": "Read a file",
                    "parameters": {"type": "object", "properties": {"file_path": {"type": "string"}}}
                }
            },
            {
                "type": "function",
                "function": {
                    "name": "get_weather",
                    "parameters": {"type": "object", "properties": {"city": {"type": "string"}}}
                }
            }
        ],
        "tool_choice": {"type": "function", "function": {"name": "read"}},
        "parallel_tool_calls": false
    });

    let translated = translate_request(&req, &model, ThinkingOutputMode::Expose).unwrap();
    assert_eq!(translated.body["tools"][0]["name"], "Read");
    assert_eq!(translated.body["tools"][1]["name"], "get_weather");
    assert_eq!(
        translated.body["tool_choice"],
        json!({"type": "tool", "name": "Read", "disable_parallel_tool_use": true})
    );

    let msgs = translated.body["messages"].as_array().unwrap();
    assert_eq!(msgs.len(), 3);
    assert_eq!(msgs[1]["role"], "assistant");
    assert_eq!(
        msgs[1]["content"],
        json!([
            {"type": "text", "text": "Reading both."},
            {"type": "tool_use", "id": "call_1", "name": "Read", "input": {"file_path": "a.txt"}},
            {"type": "tool_use", "id": "call_2", "name": "get_weather", "input": {"city": "Tokyo"}}
        ])
    );
    // Consecutive tool messages become one user turn in order.
    assert_eq!(msgs[2]["role"], "user");
    assert_eq!(
        msgs[2]["content"],
        json!([
            {"type": "tool_result", "tool_use_id": "call_1", "content": "A"},
            {"type": "tool_result", "tool_use_id": "call_2", "content": "Sunny"}
        ])
    );
}

#[test]
fn request_tool_choice_variants_and_invalid_tool_json() {
    let model = adaptive_model();
    for (choice, parallel, expected) in [
        (Some(json!("auto")), None, json!({"type": "auto"})),
        (
            Some(json!("auto")),
            Some(false),
            json!({"type": "auto", "disable_parallel_tool_use": true}),
        ),
        (Some(json!("none")), Some(false), json!({"type": "none"})),
        (
            Some(json!("required")),
            Some(false),
            json!({"type": "any", "disable_parallel_tool_use": true}),
        ),
        (
            None,
            Some(false),
            json!({"type": "auto", "disable_parallel_tool_use": true}),
        ),
    ] {
        let mut req = json!({
            "messages": [{"role": "user", "content": "hi"}],
            "tools": [{"type": "function", "function": {"name": "ping"}}]
        });
        if let Some(c) = choice {
            req.as_object_mut().unwrap().insert("tool_choice".to_string(), c);
        }
        if let Some(p) = parallel {
            req.as_object_mut()
                .unwrap()
                .insert("parallel_tool_calls".to_string(), json!(p));
        }
        let t = translate_request(&req, &model, ThinkingOutputMode::Expose).unwrap();
        assert_eq!(t.body["tool_choice"], expected);
    }

    let bad_args = json!({
        "messages": [
            {"role": "user", "content": "hi"},
            {
                "role": "assistant",
                "tool_calls": [{
                    "id": "call_bad",
                    "type": "function",
                    "function": {"name": "broken_fn", "arguments": "{not json"}
                }]
            }
        ]
    });
    let err = translate_request(&bad_args, &model, ThinkingOutputMode::Expose).unwrap_err();
    assert!(err.message.contains("broken_fn"));
    assert!(err.message.contains("call_bad"));
}

#[test]
fn request_max_tokens_stop_n_and_thinking_modes() {
    let adaptive = adaptive_model();
    let non_adaptive = non_adaptive_model();
    let unknown = ModelInfo::unknown("custom-model");

    // max_tokens precedence: max_tokens -> max_completion_tokens -> min(model, 32000) -> 8192
    let r1 = translate_request(
        &json!({"messages": [{"role": "user", "content": "hi"}], "max_tokens": 500, "max_completion_tokens": 900}),
        &adaptive,
        ThinkingOutputMode::Expose,
    )
    .unwrap();
    assert_eq!(r1.body["max_tokens"], 500);
    assert_eq!(
        r1.body["thinking"],
        json!({"type": "adaptive", "display": "summarized"})
    );

    let r2 = translate_request(
        &json!({"messages": [{"role": "user", "content": "hi"}], "max_completion_tokens": 900}),
        &adaptive,
        ThinkingOutputMode::Omit,
    )
    .unwrap();
    assert_eq!(r2.body["max_tokens"], 900);
    assert_eq!(
        r2.body["thinking"],
        json!({"type": "adaptive", "display": "omitted"})
    );

    let r3 = translate_request(
        &json!({"messages": [{"role": "user", "content": "hi"}]}),
        &non_adaptive,
        ThinkingOutputMode::Expose,
    )
    .unwrap();
    assert_eq!(r3.body["max_tokens"], MAX_DEFAULT_MODEL_TOKENS);
    assert!(r3.body.get("thinking").is_none());

    let r4 = translate_request(
        &json!({"messages": [{"role": "user", "content": "hi"}]}),
        &unknown,
        ThinkingOutputMode::Omit,
    )
    .unwrap();
    assert_eq!(r4.body["max_tokens"], DEFAULT_MAX_TOKENS);
    assert!(r4.body.get("thinking").is_none());

    // stop string & array up to 4; >4 rejected; n != 1 rejected
    let r5 = translate_request(
        &json!({
            "messages": [{"role": "user", "content": "hi"}],
            "stop": "END",
            "n": 1,
            "stream": true,
            "stream_options": {"include_usage": true},
            "frequency_penalty": 0.5
        }),
        &adaptive,
        ThinkingOutputMode::Expose,
    )
    .unwrap();
    assert_eq!(r5.body["stop_sequences"], json!(["END"]));
    assert!(r5.stream);
    assert!(r5.include_usage);
    assert!(r5.body.get("stream_options").is_none());
    assert!(r5.body.get("frequency_penalty").is_none());

    let too_many_stops = json!({
        "messages": [{"role": "user", "content": "hi"}],
        "stop": ["1", "2", "3", "4", "5"]
    });
    assert!(translate_request(&too_many_stops, &adaptive, ThinkingOutputMode::Expose).is_err());

    let bad_n = json!({
        "messages": [{"role": "user", "content": "hi"}],
        "n": 2
    });
    assert!(translate_request(&bad_n, &adaptive, ThinkingOutputMode::Expose).is_err());
}

#[test]
fn non_streaming_response_translation_expose_omit_tools_and_usage() {
    let tool_names = ToolNames::from_names(["read"]);
    let anthropic_msg = json!({
        "id": "msg_123",
        "type": "message",
        "role": "assistant",
        "model": "claude-sonnet-5-5",
        "content": [
            {"type": "thinking", "thinking": "step 1", "signature": "sig"},
            {"type": "redacted_thinking", "data": "opaque"},
            {"type": "text", "text": "Calling read."},
            {"type": "tool_use", "id": "toolu_1", "name": "Read", "input": {"file_path": "a.txt"}, "caller": {"type": "direct"}}
        ],
        "stop_reason": "tool_use",
        "usage": {
            "input_tokens": 100,
            "cache_creation_input_tokens": 20,
            "cache_read_input_tokens": 30,
            "output_tokens": 45
        }
    });

    let exposed = translate_response(&anthropic_msg, &tool_names, ThinkingOutputMode::Expose);
    assert_eq!(exposed["id"], "msg_123");
    assert_eq!(exposed["object"], "chat.completion");
    assert_eq!(exposed["choices"][0]["finish_reason"], "tool_calls");
    assert_eq!(exposed["choices"][0]["message"]["content"], "Calling read.");
    assert_eq!(exposed["choices"][0]["message"]["reasoning_content"], "step 1");
    assert_eq!(
        exposed["choices"][0]["message"]["tool_calls"][0]["function"]["name"],
        "read"
    );
    assert_eq!(
        exposed["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"],
        r#"{"file_path":"a.txt"}"#
    );
    assert_eq!(
        exposed["usage"],
        json!({"prompt_tokens": 150, "completion_tokens": 45, "total_tokens": 195})
    );

    let omitted = translate_response(&anthropic_msg, &tool_names, ThinkingOutputMode::Omit);
    assert!(
        omitted["choices"][0]["message"]
            .get("reasoning_content")
            .is_none()
    );

    assert_eq!(map_finish_reason(Some("end_turn")).as_deref(), Some("stop"));
    assert_eq!(map_finish_reason(Some("stop_sequence")).as_deref(), Some("stop"));
    assert_eq!(map_finish_reason(Some("pause_turn")).as_deref(), Some("stop"));
    assert_eq!(map_finish_reason(Some("max_tokens")).as_deref(), Some("length"));
    assert_eq!(map_finish_reason(Some("tool_use")).as_deref(), Some("tool_calls"));
    assert_eq!(
        map_finish_reason(Some("refusal")).as_deref(),
        Some("content_filter")
    );
}

fn run_sse_fixture(
    fixture: &str,
    tool_names: ToolNames,
    thinking: ThinkingOutputMode,
    include_usage: bool,
) -> Vec<String> {
    let raw = fixture_str(fixture);
    let mut decoder = SseFrameDecoder::new();
    let mut translator = StreamTranslator::new(tool_names, thinking, include_usage);
    let mut out = Vec::new();
    for (event, data) in decoder.push_bytes(raw.as_bytes()).expect("valid SSE") {
        out.extend(translator.push_event(event.as_deref(), &data));
    }
    for (event, data) in decoder.finish().expect("valid SSE finish") {
        out.extend(translator.push_event(event.as_deref(), &data));
    }
    out.extend(translator.finish());
    out
}

fn parse_openai_sse_chunks(frames: &[String]) -> (Vec<Value>, bool) {
    let mut chunks = Vec::new();
    let mut done_count = 0;
    for frame in frames {
        let payload = frame
            .strip_prefix("data: ")
            .and_then(|s| s.strip_suffix("\n\n"))
            .unwrap_or_else(|| panic!("malformed SSE frame: {frame:?}"));
        if payload == "[DONE]" {
            done_count += 1;
        } else {
            chunks.push(serde_json::from_str::<Value>(payload).expect("valid chunk json"));
        }
    }
    assert_eq!(done_count, 1, "expected exactly one [DONE] frame");
    (chunks, true)
}

#[test]
fn streaming_fixture_turn1_expose_and_omit_with_tool_mapping() {
    let tool_names = ToolNames::from_names(["read"]);

    // Expose + include_usage = true
    let frames_expose = run_sse_fixture(
        "stream_thinking_tool.sse",
        tool_names.clone(),
        ThinkingOutputMode::Expose,
        true,
    );
    let (chunks, _) = parse_openai_sse_chunks(&frames_expose);

    assert_eq!(chunks[0]["choices"][0]["delta"]["role"], "assistant");

    let mut reasoning = String::new();
    let mut content = String::new();
    let mut tool_name = String::new();
    let mut tool_args = String::new();
    let mut finish_reason = None;
    let mut usage_chunks = Vec::new();

    for c in &chunks {
        assert_eq!(c["object"], "chat.completion.chunk");
        if let Some(u) = c.get("usage") {
            usage_chunks.push(u.clone());
        }
        let Some(choice) = c["choices"].as_array().and_then(|a| a.first()) else {
            continue;
        };
        let delta = &choice["delta"];
        if let Some(r) = delta.get("reasoning_content").and_then(Value::as_str) {
            assert!(!r.is_empty());
            reasoning.push_str(r);
        }
        if let Some(t) = delta.get("content").and_then(Value::as_str) {
            content.push_str(t);
        }
        if let Some(tcs) = delta.get("tool_calls").and_then(Value::as_array) {
            for tc in tcs {
                assert_eq!(tc["index"], 0, "tool call index must be 0-based");
                if let Some(n) = tc["function"].get("name").and_then(Value::as_str) {
                    tool_name = n.to_string();
                }
                if let Some(a) = tc["function"].get("arguments").and_then(Value::as_str) {
                    tool_args.push_str(a);
                }
            }
        }
        if let Some(fr) = choice.get("finish_reason").and_then(Value::as_str) {
            finish_reason = Some(fr.to_string());
        }
    }

    assert!(reasoning.contains("Inclusion-exclusion gives 666 + 400 - 133 = 933"));
    assert!(!reasoning.contains("REDACTED"));
    assert!(content.contains("N = 800."));
    assert!(content.contains("Now I'll read the file."));
    assert_eq!(tool_name, "read");
    assert_eq!(
        serde_json::from_str::<Value>(&tool_args).unwrap(),
        json!({"file_path": "report_800.txt"})
    );
    assert_eq!(finish_reason.as_deref(), Some("tool_calls"));
    assert_eq!(usage_chunks.len(), 1);
    assert_eq!(
        usage_chunks[0],
        json!({"prompt_tokens": 462, "completion_tokens": 392, "total_tokens": 854})
    );

    // Omit + include_usage = false
    let frames_omit = run_sse_fixture(
        "stream_thinking_tool.sse",
        tool_names,
        ThinkingOutputMode::Omit,
        false,
    );
    let (chunks_omit, _) = parse_openai_sse_chunks(&frames_omit);
    for c in &chunks_omit {
        assert!(c.get("usage").is_none());
        if let Some(choice) = c["choices"].as_array().and_then(|a| a.first()) {
            assert!(choice["delta"].get("reasoning_content").is_none());
        }
    }
}

#[test]
fn streaming_fixture_turn2_text_and_stop() {
    let frames = run_sse_fixture(
        "stream_thinking_tool_turn2.sse",
        ToolNames::default(),
        ThinkingOutputMode::Expose,
        true,
    );
    let (chunks, _) = parse_openai_sse_chunks(&frames);

    let text: String = chunks
        .iter()
        .filter_map(|c| c["choices"][0]["delta"]["content"].as_str())
        .collect();
    assert_eq!(text, "BANANA");
    let finish = chunks
        .iter()
        .filter_map(|c| c["choices"][0]["finish_reason"].as_str())
        .next();
    assert_eq!(finish, Some("stop"));
    let usage = chunks.last().unwrap().get("usage").unwrap();
    assert_eq!(
        usage,
        &json!({"prompt_tokens": 644, "completion_tokens": 6, "total_tokens": 650})
    );
}

#[test]
fn streaming_mid_stream_error_and_redacted_thinking_and_disconnect() {
    let mut t = StreamTranslator::new(ToolNames::default(), ThinkingOutputMode::Expose, false);
    assert_eq!(
        t.push_event(
            Some("message_start"),
            r#"{"type":"message_start","message":{"id":"msg_1","model":"claude-sonnet-5-5","usage":{"input_tokens":10,"output_tokens":1}}}"#
        )
        .len(),
        1
    );
    assert!(
        t.push_event(
            Some("content_block_start"),
            r#"{"type":"content_block_start","index":0,"content_block":{"type":"redacted_thinking","data":"abc"}}"#
        )
        .is_empty()
    );
    let err_frames = t.push_event(
        Some("error"),
        r#"{"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}"#,
    );
    assert_eq!(err_frames.len(), 2);
    assert!(err_frames[0].contains("overloaded_error"));
    assert!(err_frames[0].contains("Overloaded"));
    assert_eq!(err_frames[1], "data: [DONE]\n\n");
    assert!(t.is_finished());
    assert!(t.finish().is_empty());

    // Truncated stream (e.g. upstream drop before message_stop) flushes error + [DONE].
    let mut truncated = StreamTranslator::new(ToolNames::default(), ThinkingOutputMode::Expose, false);
    truncated.push_event(
        Some("message_start"),
        r#"{"type":"message_start","message":{"id":"msg_2","model":"claude-sonnet-5-5","usage":{"input_tokens":5,"output_tokens":1}}}"#,
    );
    let flush = truncated.finish();
    assert_eq!(flush.len(), 2);
    assert!(flush[0].contains("upstream_truncated"));
    assert_eq!(flush[1], "data: [DONE]\n\n");
}

#[test]
fn streaming_chunks_large_utf8_text_without_splitting_emoji() {
    let mut t = StreamTranslator::new(ToolNames::default(), ThinkingOutputMode::Expose, false);
    t.push_event(
        Some("message_start"),
        r#"{"type":"message_start","message":{"id":"msg_u","model":"claude-sonnet-5-5","usage":{"input_tokens":1,"output_tokens":1}}}"#,
    );
    t.push_event(
        Some("content_block_start"),
        r#"{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}"#,
    );
    let big_text = format!("{}😀tail", "a".repeat(CHUNK_SIZE_BYTES - 1));
    let delta_json = json!({
        "type": "content_block_delta",
        "index": 0,
        "delta": {"type": "text_delta", "text": big_text}
    })
    .to_string();
    let frames = t.push_event(Some("content_block_delta"), &delta_json);
    assert_eq!(frames.len(), 2);
    let c0: Value = serde_json::from_str(frames[0].strip_prefix("data: ").unwrap().trim()).unwrap();
    let c1: Value = serde_json::from_str(frames[1].strip_prefix("data: ").unwrap().trim()).unwrap();
    assert_eq!(
        c0["choices"][0]["delta"]["content"],
        "a".repeat(CHUNK_SIZE_BYTES - 1)
    );
    assert_eq!(c1["choices"][0]["delta"]["content"], "😀tail");
}

#[test]
fn parses_models_list_capabilities() {
    let payload = json!({
        "data": [
            {
                "id": "claude-sonnet-5-5",
                "max_tokens": 128000,
                "capabilities": {
                    "thinking": {
                        "types": {
                            "adaptive": {"supported": true},
                            "between_tools": {"supported": true}
                        }
                    }
                }
            },
            {
                "id": "claude-sonnet-4-5-20250929",
                "max_tokens": 64000,
                "capabilities": {
                    "thinking": {
                        "types": {
                            "adaptive": {"supported": false},
                            "between_tools": {"supported": false}
                        }
                    }
                }
            }
        ]
    });
    let models = parse_models_response(&payload);
    assert_eq!(models.len(), 2);
    assert_eq!(models[0], adaptive_model());
    assert_eq!(models[1], non_adaptive_model());
}

#[test]
fn tool_choice_without_tools_omits_auto_none_and_rejects_required_or_named() {
    let model = adaptive_model();
    for tools_field in [None, Some(json!([]))] {
        for tc in ["auto", "none"] {
            let mut req = json!({
                "messages": [{"role": "user", "content": "hi"}],
                "tool_choice": tc
            });
            if let Some(t) = &tools_field {
                req.as_object_mut()
                    .unwrap()
                    .insert("tools".to_string(), t.clone());
            }
            let translated = translate_request(&req, &model, ThinkingOutputMode::Expose).unwrap();
            assert!(translated.body.get("tools").is_none());
            assert!(
                translated.body.get("tool_choice").is_none(),
                "tool_choice '{tc}' must be omitted without tools: {}",
                translated.body
            );
        }

        for bad_tc in [
            json!("required"),
            json!({"type": "function", "function": {"name": "read"}}),
        ] {
            let mut req = json!({
                "messages": [{"role": "user", "content": "hi"}],
                "tool_choice": bad_tc
            });
            if let Some(t) = &tools_field {
                req.as_object_mut()
                    .unwrap()
                    .insert("tools".to_string(), t.clone());
            }
            let err = translate_request(&req, &model, ThinkingOutputMode::Expose).unwrap_err();
            assert!(
                err.message.contains("tool_choice"),
                "expected error naming tool_choice, got: {}",
                err.message
            );
        }
    }
}

#[test]
fn streaming_reasoning_deltas_enforce_max_text_bytes() {
    let mut tr = StreamTranslator::new(ToolNames::default(), ThinkingOutputMode::Expose, false);
    tr.push_event(
        Some("message_start"),
        &json!({
            "type": "message_start",
            "message": {"id": "msg_r", "model": "claude-sonnet-5-5", "usage": {"input_tokens": 1, "output_tokens": 1}}
        })
        .to_string(),
    );
    tr.push_event(
        Some("content_block_start"),
        &json!({
            "type": "content_block_start",
            "index": 0,
            "content_block": {"type": "thinking", "thinking": ""}
        })
        .to_string(),
    );

    let chunk = "a".repeat(64 * 1024);
    let mut frames = Vec::new();
    for _ in 0..((MAX_TEXT_BYTES / chunk.len()) + 2) {
        frames.extend(
            tr.push_event(
                Some("content_block_delta"),
                &json!({
                    "type": "content_block_delta",
                    "index": 0,
                    "delta": {"type": "thinking_delta", "thinking": chunk}
                })
                .to_string(),
            ),
        );
    }

    assert!(
        tr.is_finished(),
        "reasoning over MAX_TEXT_BYTES must finish stream"
    );
    assert!(frames.iter().any(|f| f.contains("text_too_large")));
    assert!(frames.iter().any(|f| f == "data: [DONE]\n\n"));
}

#[test]
fn tool_ids_the_api_refuses_are_shortened_alike_in_call_and_result() {
    // An Antigravity id: `<call id>~<thought signature>` (#041).
    let signed = |call: &str| format!("{call}~{}", "Sig+/=".repeat(2_000));
    let request = |one: &str, two: &str| {
        json!({
            "model": "m",
            "messages": [
                {"role": "user", "content": "go"},
                {"role": "assistant", "tool_calls": [
                    {"id": one, "type": "function", "function": {"name": "f", "arguments": "{}"}},
                    {"id": two, "type": "function", "function": {"name": "f", "arguments": "{}"}}
                ]},
                {"role": "tool", "tool_call_id": one, "content": "A"},
                {"role": "tool", "tool_call_id": two, "content": "B"}
            ]
        })
    };
    let ids = |req: &Value| {
        let body = translate_request(req, &adaptive_model(), ThinkingOutputMode::Omit)
            .unwrap()
            .body;
        let calls = &body["messages"][1]["content"];
        let results = &body["messages"][2]["content"];
        [
            &calls[0]["id"],
            &calls[1]["id"],
            &results[0]["tool_use_id"],
            &results[1]["tool_use_id"],
        ]
        .map(|v| v.as_str().unwrap().to_string())
    };

    let out = ids(&request(&signed("call_1"), &signed("call_2")));
    for id in &out {
        assert!(
            id.len() <= 40
                && id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-'),
            "{id}"
        );
    }
    assert_eq!(out[0], out[2]);
    assert_eq!(out[1], out[3]);
    assert_ne!(out[0], out[1]);
    assert_eq!(
        ids(&request("call_1", "call_2")),
        ["call_1", "call_2", "call_1", "call_2"]
    );
}
