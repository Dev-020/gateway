//! Step B1 tests: pure OpenAI <-> Antigravity (Gemini-format) wire translation and A0 SSE fixtures.

use std::fs;
use std::path::Path;

use gateway::api::sse::{CHUNK_SIZE_BYTES, MAX_TEXT_BYTES, MAX_TOOL_ARGUMENT_BYTES, MAX_TOOL_CALLS};
use gateway::config::ThinkingOutputMode;
use gateway::subscriptions::antigravity::translate::{
    FinishMapping, MAX_STOP_SEQUENCES, ModelInfo, ResponseAggregator, SseFrameDecoder, StreamTranslator,
    build_envelope, decode_tool_call_id, encode_tool_call_id, map_finish_reason, translate_request,
    translate_request_with_thinking, translate_response, translate_response_with_meta,
    translate_response_with_options,
};
use serde_json::{Value, json};

fn fixture_bytes(name: &str) -> Vec<u8> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("antigravity")
        .join(name);
    fs::read(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()))
}

fn gemini_model() -> ModelInfo {
    ModelInfo::unknown("gemini-3-flash")
}

fn claude_model() -> ModelInfo {
    ModelInfo::unknown("claude-sonnet-5-5-low")
}

fn run_sse_bytes(raw: &[u8], include_usage: bool, chunk_size: usize) -> Vec<String> {
    let mut decoder = SseFrameDecoder::new();
    let mut translator = StreamTranslator::new(include_usage);
    let mut out = Vec::new();
    for piece in raw.chunks(chunk_size.max(1)) {
        for (event, data) in decoder.push_bytes(piece).expect("valid SSE chunk") {
            out.extend(translator.push_event(event.as_deref(), &data));
        }
    }
    for (event, data) in decoder.finish().expect("valid SSE finish") {
        out.extend(translator.push_event(event.as_deref(), &data));
    }
    out.extend(translator.finish());
    out
}

fn parse_openai_sse_chunks(frames: &[String]) -> Vec<Value> {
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
    chunks
}

#[test]
fn request_minimal_envelope_and_family_thinking_and_temp_top_p() {
    let req = json!({
        "model": "antigravity/gemini-3-flash",
        "messages": [
            {"role": "system", "content": "Be concise."},
            {"role": "developer", "content": [{"type": "text", "text": "Stay accurate."}]},
            {"role": "user", "content": "Hi"}
        ],
        "temperature": 0.25,
        "top_p": 0.9,
        "max_tokens": 512,
        "stop": ["END", "STOP"],
        "n": 1,
        "stream": true,
        "stream_options": {"include_usage": true},
        "frequency_penalty": 0.5,
        "user": "alice"
    });

    // Gemini family includes thinkingConfig { includeThoughts: true }
    let gem = translate_request(&req, &gemini_model()).unwrap();
    assert!(gem.stream);
    assert!(gem.include_usage);
    assert_eq!(
        gem.body["systemInstruction"],
        json!({
            "role": "user",
            "parts": [
                {"text": "Be concise."},
                {"text": "Stay accurate."}
            ]
        })
    );
    assert_eq!(
        gem.body["contents"],
        json!([{"role": "user", "parts": [{"text": "Hi"}]}])
    );
    assert_eq!(
        gem.body["generationConfig"],
        json!({
            "maxOutputTokens": 512,
            "temperature": 0.25,
            "topP": 0.9,
            "stopSequences": ["END", "STOP"],
            "thinkingConfig": {"includeThoughts": true}
        })
    );

    let env = gem.into_envelope("proj-1234", "gemini-3-flash");
    let env_obj = env.as_object().unwrap();
    assert_eq!(env_obj.len(), 3);
    assert_eq!(env_obj["project"], "proj-1234");
    assert_eq!(env_obj["model"], "gemini-3-flash");
    assert!(env_obj.get("requestType").is_none());
    assert!(env_obj.get("userAgent").is_none());
    assert!(env_obj.get("requestId").is_none());
    assert!(env_obj.get("sessionId").is_none());
    assert!(env_obj.get("labels").is_none());

    // Claude family forwards temperature and topP, omits thinkingConfig
    let claude = translate_request(&req, &claude_model()).unwrap();
    assert_eq!(
        claude.body["generationConfig"],
        json!({
            "maxOutputTokens": 512,
            "temperature": 0.25,
            "topP": 0.9,
            "stopSequences": ["END", "STOP"]
        })
    );
    assert!(claude.body["generationConfig"].get("thinkingConfig").is_none());

    // When neither max_tokens/max_completion_tokens/temp/top_p/stop is given:
    // Gemini still gets thinkingConfig; Claude omits generationConfig completely.
    let bare = json!({"messages": [{"role": "user", "content": "Hi"}]});
    let bare_gem = translate_request(&bare, &gemini_model()).unwrap();
    assert_eq!(
        bare_gem.body["generationConfig"],
        json!({"thinkingConfig": {"includeThoughts": true}})
    );
    let bare_claude = translate_request(&bare, &claude_model()).unwrap();
    assert!(bare_claude.body.get("generationConfig").is_none());

    // max_completion_tokens fallback works and max_tokens takes precedence
    let max_comp = translate_request(
        &json!({
            "messages": [{"role": "user", "content": "Hi"}],
            "max_completion_tokens": 333
        }),
        &claude_model(),
    )
    .unwrap();
    assert_eq!(max_comp.body["generationConfig"]["maxOutputTokens"], 333);

    let envelope_direct = build_envelope("p", "m", json!({"contents": []}));
    assert_eq!(
        envelope_direct,
        json!({"project": "p", "model": "m", "request": {"contents": []}})
    );
}

#[test]
fn request_n_and_stop_limits() {
    for model in [gemini_model(), claude_model()] {
        let bad_n = json!({
            "messages": [{"role": "user", "content": "hi"}],
            "n": 2
        });
        assert!(translate_request(&bad_n, &model).is_err());

        // 5 stop sequences accepted
        let ok_stops = json!({
            "messages": [{"role": "user", "content": "hi"}],
            "stop": ["1", "2", "3", "4", "5"]
        });
        let t = translate_request(&ok_stops, &model).unwrap();
        assert_eq!(
            t.body["generationConfig"]["stopSequences"]
                .as_array()
                .unwrap()
                .len(),
            MAX_STOP_SEQUENCES
        );

        // 6 stop sequences rejected
        let too_many = json!({
            "messages": [{"role": "user", "content": "hi"}],
            "stop": ["1", "2", "3", "4", "5", "6"]
        });
        assert!(translate_request(&too_many, &model).is_err());

        // String stop works
        let str_stop = json!({
            "messages": [{"role": "user", "content": "hi"}],
            "stop": "DONE"
        });
        let t2 = translate_request(&str_stop, &model).unwrap();
        assert_eq!(t2.body["generationConfig"]["stopSequences"], json!(["DONE"]));
    }
}

#[test]
fn thought_signature_id_encoding_and_decoding_round_trip() {
    // Exact 232-char signatures from probe A0 (one without '=', one with '=')
    let sig_no_pad = "EqsBCqgBAVjVB3u3LGmlWY5fjf33jIi7VjTUz06YFY2KFKaAyVkr4bcUZsAT04Us+dLBqqVx/8hmKBBO+qo/mOm32oB9xpjijPmg+as3KbJ8BbQIHIWl8l5VK4gCXRb0jafkiRM/de7wpXQeZs3oSD58ErJYJwR09OpDLI3Rf+9IKhiIh/5HW+mUea59D34QnGn2mJ5GuRkb0n5HM8hwkiRTNH3CLNQIxqACMNI+";
    let sig_one_pad = "EqoBCqcBAVjVB3v6cW67rMSkyqxG5gUFsyeAGTwiTGe+cK7EVqVNffxT5g8CgVDgH8ilaMerNzEQb2ubfPY0cKJxu828eD9NkmVhBRg75d6AohqyfVAURTLgN8SU//zB4lTh0wrVNiobUf10Mud/UcOhk40TJ+rQ3JOPLb2S4CZ4wNDXfrSGKDJZxh1pu4KQcNhBgDqdLaqfwthiSlUQ/AnXISvCi6fdDOh4EPQ=";
    let sig_two_pad = "YWJjZA==";

    for sig in [sig_no_pad, sig_one_pad, sig_two_pad] {
        let encoded = encode_tool_call_id("call_123", Some(sig));
        assert!(encoded.starts_with("call_123~"));
        let suffix = encoded.split_once('~').unwrap().1;
        assert!(!suffix.contains('+'));
        assert!(!suffix.contains('/'));
        assert!(!suffix.contains('='));

        let (call_id, decoded) = decode_tool_call_id(&encoded);
        assert_eq!(call_id, "call_123");
        assert_eq!(decoded.as_deref(), Some(sig));
    }

    // Without signature: plain id round trip
    let plain = encode_tool_call_id("toolu_vrtx_01", None);
    assert_eq!(plain, "toolu_vrtx_01");
    assert_eq!(decode_tool_call_id(&plain), ("toolu_vrtx_01", None));
}

#[test]
fn request_multi_turn_tools_parallel_signatures_grouping_and_errors() {
    let sig = "EqoBCqcBAVjVB3v6cW67rMSkyqxG5gUFsyeAGTwiTGe+cK7EVqVNffxT5g8CgVDgH8ilaMerNzEQb2ubfPY0cKJxu828eD9NkmVhBRg75d6AohqyfVAURTLgN8SU//zB4lTh0wrVNiobUf10Mud/UcOhk40TJ+rQ3JOPLb2S4CZ4wNDXfrSGKDJZxh1pu4KQcNhBgDqdLaqfwthiSlUQ/AnXISvCi6fdDOh4EPQ=";
    let encoded_first = encode_tool_call_id("call_first", Some(sig));

    let req = json!({
        "messages": [
            {"role": "user", "content": "Check Tokyo and Paris weather"},
            {
                "role": "assistant",
                "content": [
                    {"type": "thinking", "thinking": "ignored"},
                    {"type": "text", "text": "Checking both."}
                ],
                "tool_calls": [
                    {
                        "id": encoded_first,
                        "type": "function",
                        "function": {"name": "get_weather", "arguments": "{\"city\":\"Tokyo\"}"}
                    },
                    {
                        "id": "call_second",
                        "type": "function",
                        "function": {"name": "get_weather", "arguments": "{\"city\":\"Paris\"}"}
                    }
                ]
            },
            {"role": "tool", "tool_call_id": encoded_first, "content": "{\"temp\":\"22C\"}"},
            {"role": "tool", "tool_call_id": "call_second", "content": "Rainy, 15C"}
        ]
    });

    for model in [gemini_model(), claude_model()] {
        let t = translate_request(&req, &model).unwrap();
        let contents = t.body["contents"].as_array().unwrap();
        assert_eq!(contents.len(), 3);
        assert_eq!(contents[0]["role"], "user");
        assert_eq!(contents[1]["role"], "model");
        assert_eq!(
            contents[1]["parts"],
            json!([
                {"text": "Checking both."},
                {
                    "functionCall": {"name": "get_weather", "args": {"city": "Tokyo"}, "id": "call_first"},
                    "thoughtSignature": sig
                },
                {
                    "functionCall": {"name": "get_weather", "args": {"city": "Paris"}, "id": "call_second"}
                }
            ])
        );
        // Consecutive tool results merge into one user content in order; ids omit ~signature
        assert_eq!(contents[2]["role"], "user");
        assert_eq!(
            contents[2]["parts"],
            json!([
                {
                    "functionResponse": {
                        "name": "get_weather",
                        "id": "call_first",
                        "response": {"temp": "22C"}
                    }
                },
                {
                    "functionResponse": {
                        "name": "get_weather",
                        "id": "call_second",
                        "response": {"output": "Rainy, 15C"}
                    }
                }
            ])
        );

        // Unknown tool_call_id -> 400 naming the id
        let missing_id = json!({
            "messages": [
                {"role": "user", "content": "hi"},
                {"role": "tool", "tool_call_id": "call_missing_999", "content": "ok"}
            ]
        });
        let err = translate_request(&missing_id, &model).unwrap_err();
        assert_eq!(err.code, "invalid_request_error");
        assert!(err.message.contains("call_missing_999"));

        // Invalid JSON arguments -> 400 naming the call
        let bad_args = json!({
            "messages": [
                {"role": "user", "content": "hi"},
                {
                    "role": "assistant",
                    "tool_calls": [{
                        "id": "call_bad_args",
                        "type": "function",
                        "function": {"name": "broken_tool", "arguments": "{not valid json"}
                    }]
                }
            ]
        });
        let err = translate_request(&bad_args, &model).unwrap_err();
        assert!(err.message.contains("broken_tool"));
        assert!(err.message.contains("call_bad_args"));
    }
}

#[test]
fn request_schema_cleaning_refs_cycles_and_tool_choice() {
    let req_with_refs = json!({
        "messages": [{"role": "user", "content": "hi"}],
        "tools": [{
            "type": "function",
            "function": {
                "name": "create_order",
                "description": "Create an order",
                "parameters": {
                    "$schema": "https://json-schema.org/draft/2020-12/schema",
                    "$defs": {
                        "Address": {
                            "type": "object",
                            "properties": {
                                "city": {"type": "string"}
                            },
                            "required": ["city"]
                        }
                    },
                    "definitions": {
                        "definitions": {"type": "string"}
                    },
                    "properties": {
                        "billing": {"$ref": "#/$defs/Address"},
                        "shipping": {"$ref": "#/$defs/Address", "description": "Where to ship"},
                        "definitions": {"$ref": "#/definitions/definitions"}
                    },
                    "required": ["billing"]
                }
            }
        }],
        "tool_choice": {"type": "function", "function": {"name": "create_order"}}
    });

    for model in [gemini_model(), claude_model()] {
        let t = translate_request(&req_with_refs, &model).unwrap();
        let decl = &t.body["tools"][0]["functionDeclarations"][0];
        assert_eq!(decl["name"], "create_order");
        let schema = &decl["parametersJsonSchema"];
        assert_eq!(schema["type"], "object");
        assert!(schema.get("$schema").is_none());
        assert!(schema.get("$defs").is_none());
        assert!(schema.get("definitions").is_none());
        // User property literally named "definitions" must be preserved
        assert_eq!(schema["properties"]["definitions"], json!({"type": "string"}));
        assert_eq!(
            schema["properties"]["billing"],
            json!({
                "type": "object",
                "properties": {"city": {"type": "string"}},
                "required": ["city"]
            })
        );
        assert_eq!(schema["properties"]["shipping"]["description"], "Where to ship");
        assert_eq!(
            t.body["toolConfig"],
            json!({
                "functionCallingConfig": {
                    "mode": "ANY",
                    "allowedFunctionNames": ["create_order"]
                }
            })
        );
    }

    // Cycle and unresolvable $ref -> 400 naming the tool
    for (bad_params, expected_substr) in [
        (
            json!({
                "type": "object",
                "$defs": {
                    "Node": {
                        "type": "object",
                        "properties": {"next": {"$ref": "#/$defs/Node"}}
                    }
                },
                "properties": {"root": {"$ref": "#/$defs/Node"}}
            }),
            "tree_tool",
        ),
        (
            json!({
                "type": "object",
                "properties": {"x": {"$ref": "#/$defs/DoesNotExist"}}
            }),
            "tree_tool",
        ),
        (
            json!({
                "type": "object",
                "properties": {"x": {"$ref": "https://example.com/ext.json"}}
            }),
            "tree_tool",
        ),
    ] {
        let bad_req = json!({
            "messages": [{"role": "user", "content": "hi"}],
            "tools": [{
                "type": "function",
                "function": {"name": "tree_tool", "parameters": bad_params}
            }]
        });
        let err = translate_request(&bad_req, &gemini_model()).unwrap_err();
        assert!(
            err.message.contains(expected_substr),
            "expected tool name in error: {}",
            err.message
        );
    }

    // tool_choice with and without tools
    for model in [gemini_model(), claude_model()] {
        for (choice, expected) in [
            (json!("auto"), None),
            (
                json!("none"),
                Some(json!({"functionCallingConfig": {"mode": "NONE"}})),
            ),
            (
                json!("required"),
                Some(json!({"functionCallingConfig": {"mode": "ANY"}})),
            ),
        ] {
            let req = json!({
                "messages": [{"role": "user", "content": "hi"}],
                "tools": [{"type": "function", "function": {"name": "ping"}}],
                "tool_choice": choice
            });
            let t = translate_request(&req, &model).unwrap();
            assert_eq!(t.body.get("toolConfig").cloned(), expected);
        }

        for tools_val in [None, Some(json!([]))] {
            for ok_choice in ["auto", "none"] {
                let mut req = json!({
                    "messages": [{"role": "user", "content": "hi"}],
                    "tool_choice": ok_choice
                });
                if let Some(tv) = &tools_val {
                    req.as_object_mut().unwrap().insert("tools".into(), tv.clone());
                }
                let t = translate_request(&req, &model).unwrap();
                assert!(t.body.get("tools").is_none());
                assert!(t.body.get("toolConfig").is_none());
            }

            for bad_choice in [
                json!("required"),
                json!({"type": "function", "function": {"name": "ping"}}),
            ] {
                let mut req = json!({
                    "messages": [{"role": "user", "content": "hi"}],
                    "tool_choice": bad_choice
                });
                if let Some(tv) = &tools_val {
                    req.as_object_mut().unwrap().insert("tools".into(), tv.clone());
                }
                let err = translate_request(&req, &model).unwrap_err();
                assert!(err.message.contains("tool_choice"));
            }
        }
    }
}

#[test]
fn request_images_data_uri_and_http_rejection() {
    for model in [gemini_model(), claude_model()] {
        let ok_req = json!({
            "messages": [{
                "role": "user",
                "content": [
                    {"type": "text", "text": "What color?"},
                    {"type": "image_url", "image_url": {"url": "data:image/png;base64,iVBORw0KGgo="}}
                ]
            }]
        });
        let t = translate_request(&ok_req, &model).unwrap();
        assert_eq!(
            t.body["contents"][0]["parts"],
            json!([
                {"text": "What color?"},
                {"inlineData": {"mimeType": "image/png", "data": "iVBORw0KGgo="}}
            ])
        );

        let url_req = json!({
            "messages": [{
                "role": "user",
                "content": [{"type": "image_url", "image_url": {"url": "https://example.com/cat.png"}}]
            }]
        });
        let err = translate_request(&url_req, &model).unwrap_err();
        assert_eq!(err.code, "invalid_request_error");
        assert!(err.message.contains("images must be sent as data URIs"));

        let audio_req = json!({
            "messages": [{
                "role": "user",
                "content": [{"type": "input_audio", "input_audio": {"data": "abc", "format": "wav"}}]
            }]
        });
        let audio_err = translate_request(&audio_req, &model).unwrap_err();
        assert_eq!(audio_err.code, "unsupported_content");
    }
}

#[test]
fn reply_fixtures_gemini_plain_max_tokens_and_tools_streamed_and_aggregated() {
    // 1. Gemini plain (streamed with include_usage=true and false, and aggregated)
    let plain_raw = fixture_bytes("gemini_plain.sse");
    let frames = run_sse_bytes(&plain_raw, true, 17);
    let chunks = parse_openai_sse_chunks(&frames);
    assert_eq!(chunks[0]["choices"][0]["delta"]["role"], "assistant");
    assert_eq!(chunks[0]["id"], "TOIda-OVLoXz2roPpI6V8Qg");
    assert_eq!(chunks[0]["model"], "gemini-3-flash");
    let text: String = chunks
        .iter()
        .filter_map(|c| c["choices"].get(0)?.get("delta")?.get("content")?.as_str())
        .collect();
    assert_eq!(text, "PONG");
    // Empty thought part in fixture must be skipped
    assert!(chunks.iter().all(|c| {
        c["choices"]
            .get(0)
            .and_then(|ch| ch["delta"].get("reasoning_content"))
            .is_none()
    }));
    let finish = chunks
        .iter()
        .filter_map(|c| c["choices"].get(0)?.get("finish_reason")?.as_str())
        .next();
    assert_eq!(finish, Some("stop"));
    assert_eq!(
        chunks.last().unwrap()["usage"],
        json!({"prompt_tokens": 9, "completion_tokens": 2, "total_tokens": 11})
    );

    let frames_no_usage = run_sse_bytes(&plain_raw, false, 64);
    let chunks_no_usage = parse_openai_sse_chunks(&frames_no_usage);
    assert!(chunks_no_usage.iter().all(|c| c.get("usage").is_none()));

    let agg_plain = translate_response(&plain_raw).unwrap();
    assert_eq!(agg_plain["object"], "chat.completion");
    assert_eq!(agg_plain["choices"][0]["message"]["content"], "PONG");
    assert_eq!(agg_plain["choices"][0]["finish_reason"], "stop");
    assert_eq!(
        agg_plain["usage"],
        json!({"prompt_tokens": 9, "completion_tokens": 2, "total_tokens": 11})
    );

    // 2. MAX_TOKENS fixture
    let max_raw = fixture_bytes("gemini_max_tokens.sse");
    let max_agg = translate_response(&max_raw).unwrap();
    assert_eq!(max_agg["choices"][0]["message"]["content"], "V");
    assert_eq!(max_agg["choices"][0]["finish_reason"], "length");

    // 3. Gemini tool round 1 (thoughtSignature encoded into id) -> replay -> round 2
    let r1_raw = fixture_bytes("gemini_tool_round1.sse");
    let r1_frames = run_sse_bytes(&r1_raw, true, 13);
    let r1_chunks = parse_openai_sse_chunks(&r1_frames);
    let tc_delta = r1_chunks
        .iter()
        .find_map(|c| c["choices"].get(0)?.get("delta")?.get("tool_calls")?.get(0))
        .unwrap();
    let encoded_id = tc_delta["id"].as_str().unwrap().to_string();
    assert!(encoded_id.starts_with("call_14736953947565713651~"));
    assert_eq!(tc_delta["index"], 0);
    assert_eq!(tc_delta["function"]["name"], "get_weather");
    assert_eq!(
        serde_json::from_str::<Value>(tc_delta["function"]["arguments"].as_str().unwrap()).unwrap(),
        json!({"city": "Tokyo"})
    );
    let r1_finish = r1_chunks
        .iter()
        .filter_map(|c| c["choices"].get(0)?.get("finish_reason")?.as_str())
        .next();
    assert_eq!(r1_finish, Some("tool_calls"));

    let r1_agg = translate_response(&r1_raw).unwrap();
    assert_eq!(r1_agg["choices"][0]["finish_reason"], "tool_calls");
    assert!(r1_agg["choices"][0]["message"].get("content").is_none());
    assert_eq!(r1_agg["choices"][0]["message"]["tool_calls"][0]["id"], encoded_id);

    // Replay round 1 output in round 2 request -> restores exact 232-char thoughtSignature
    let r2_req = json!({
        "messages": [
            {"role": "user", "content": "Call get_weather for Tokyo."},
            r1_agg["choices"][0]["message"],
            {"role": "tool", "tool_call_id": encoded_id, "content": "{\"temp\":\"22C\",\"condition\":\"sunny\"}"}
        ]
    });
    let r2_translated = translate_request(&r2_req, &gemini_model()).unwrap();
    let model_part = &r2_translated.body["contents"][1]["parts"][0];
    assert_eq!(model_part["functionCall"]["id"], "call_14736953947565713651");
    assert_eq!(model_part["thoughtSignature"].as_str().unwrap().len(), 232);

    let r2_raw = fixture_bytes("gemini_tool_round2.sse");
    let r2_agg = translate_response(&r2_raw).unwrap();
    assert_eq!(
        r2_agg["choices"][0]["message"]["content"],
        "The weather in Tokyo is currently sunny with a temperature of 22°C."
    );

    // 4. Parallel calls fixture (first has signature, second does not)
    let par_raw = fixture_bytes("gemini_parallel_tools.sse");
    let par_frames = run_sse_bytes(&par_raw, true, 19);
    let par_chunks = parse_openai_sse_chunks(&par_frames);
    let par_tcs: Vec<&Value> = par_chunks
        .iter()
        .filter_map(|c| c["choices"].get(0)?.get("delta")?.get("tool_calls")?.as_array())
        .flatten()
        .collect();
    assert_eq!(par_tcs.len(), 2);
    assert_eq!(par_tcs[0]["index"], 0);
    assert!(
        par_tcs[0]["id"]
            .as_str()
            .unwrap()
            .starts_with("call_14570714264948892115~")
    );
    assert_eq!(par_tcs[1]["index"], 1);
    assert_eq!(par_tcs[1]["id"], "call_14570714264948895478");

    let par_agg = translate_response(&par_raw).unwrap();
    assert_eq!(par_agg["choices"][0]["finish_reason"], "tool_calls");
    assert_eq!(
        par_agg["choices"][0]["message"]["tool_calls"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn reply_fixtures_claude_family_streamed_and_aggregated() {
    let plain_raw = fixture_bytes("claude_plain.sse");
    let frames = run_sse_bytes(&plain_raw, true, 11);
    let chunks = parse_openai_sse_chunks(&frames);
    assert_eq!(chunks[0]["model"], "claude-sonnet-5-5-low");
    let agg_plain = translate_response(&plain_raw).unwrap();
    assert_eq!(agg_plain["choices"][0]["message"]["content"], "PONG");
    assert_eq!(
        agg_plain["usage"],
        json!({"prompt_tokens": 21, "completion_tokens": 5, "total_tokens": 26})
    );

    let r1_raw = fixture_bytes("claude_tool_round1.sse");
    let r1_agg = translate_response(&r1_raw).unwrap();
    assert_eq!(r1_agg["choices"][0]["finish_reason"], "tool_calls");
    assert_eq!(
        r1_agg["choices"][0]["message"]["tool_calls"][0]["id"],
        "toolu_vrtx_01EruLPZiL26mELqVMtX3BGV"
    );

    let r2_raw = fixture_bytes("claude_tool_round2.sse");
    let r2_agg =
        translate_response_with_meta(&r2_raw, Some("antigravity/claude-sonnet-5-5-low"), 12345).unwrap();
    assert_eq!(r2_agg["model"], "antigravity/claude-sonnet-5-5-low");
    assert_eq!(r2_agg["created"], 12345);
    assert_eq!(
        r2_agg["choices"][0]["message"]["content"],
        "Tokyo's temperature is 22°C right now."
    );
}

#[test]
fn reply_unwrapped_thought_parts_usage_and_generated_call_id() {
    // Unwrapped JSON (no outer "response"), thought parts with usageMetadata across chunks, missing functionCall id
    let sse = concat!(
        "data: {\"candidates\":[{\"content\":{\"parts\":[{\"thought\":true,\"text\":\"Step 1. \"}]}}],\"usageMetadata\":{\"promptTokenCount\":49,\"totalTokenCount\":49}}\n\n",
        "data: {\"candidates\":[{\"content\":{\"parts\":[{\"thought\":true,\"text\":\"\"},{\"text\":\"391\"},{\"functionCall\":{\"name\":\"verify\",\"args\":{\"n\":391}}}]}}]}\n\n",
        "data: {\"candidates\":[{\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":49,\"candidatesTokenCount\":4,\"thoughtsTokenCount\":59,\"totalTokenCount\":112}}\n\n",
        "data: [DONE]\n\n"
    );

    let frames = run_sse_bytes(sse.as_bytes(), true, 3);
    let chunks = parse_openai_sse_chunks(&frames);

    let reasoning: String = chunks
        .iter()
        .filter_map(|c| {
            c["choices"]
                .get(0)?
                .get("delta")?
                .get("reasoning_content")?
                .as_str()
        })
        .collect();
    assert_eq!(reasoning, "Step 1. ");

    let text: String = chunks
        .iter()
        .filter_map(|c| c["choices"].get(0)?.get("delta")?.get("content")?.as_str())
        .collect();
    assert_eq!(text, "391");

    let call_id = chunks
        .iter()
        .find_map(|c| {
            c["choices"]
                .get(0)?
                .get("delta")?
                .get("tool_calls")?
                .get(0)?
                .get("id")?
                .as_str()
        })
        .unwrap();
    assert!(call_id.starts_with("call_"));
    assert_eq!(call_id.len(), "call_".len() + 8);
    assert!(call_id["call_".len()..].chars().all(|c| c.is_ascii_hexdigit()));

    let usage = chunks.last().unwrap().get("usage").unwrap();
    assert_eq!(
        usage,
        &json!({"prompt_tokens": 49, "completion_tokens": 63, "total_tokens": 112})
    );

    let agg = translate_response(sse.as_bytes()).unwrap();
    assert_eq!(agg["choices"][0]["message"]["reasoning_content"], "Step 1. ");
    assert_eq!(agg["choices"][0]["message"]["content"], "391");
    assert_eq!(agg["choices"][0]["finish_reason"], "tool_calls");
    assert_eq!(
        agg["usage"],
        json!({"prompt_tokens": 49, "completion_tokens": 63, "total_tokens": 112})
    );
}

#[test]
fn reply_all_finish_reasons_errors_and_truncated_stream() {
    assert_eq!(
        map_finish_reason(Some("STOP"), false),
        Some(FinishMapping::Reason("stop".to_string()))
    );
    assert_eq!(
        map_finish_reason(Some("STOP"), true),
        Some(FinishMapping::Reason("tool_calls".to_string()))
    );
    assert_eq!(
        map_finish_reason(Some("MAX_TOKENS"), false),
        Some(FinishMapping::Reason("length".to_string()))
    );
    for safety_reason in [
        "SAFETY",
        "RECITATION",
        "BLOCKLIST",
        "PROHIBITED_CONTENT",
        "SPII",
        "IMAGE_SAFETY",
    ] {
        assert_eq!(
            map_finish_reason(Some(safety_reason), false),
            Some(FinishMapping::Reason("content_filter".to_string())),
            "{safety_reason}"
        );
        let sse = format!(
            "data: {{\"response\":{{\"candidates\":[{{\"finishReason\":\"{safety_reason}\"}}]}}}} \n\n"
        );
        let agg = translate_response(sse.as_bytes()).unwrap();
        assert_eq!(agg["choices"][0]["finish_reason"], "content_filter");
    }
    assert_eq!(
        map_finish_reason(Some("MALFORMED_FUNCTION_CALL"), false),
        Some(FinishMapping::MalformedFunctionCall)
    );
    assert_eq!(
        map_finish_reason(Some("OTHER_FUTURE_REASON"), false),
        Some(FinishMapping::Reason("stop".to_string()))
    );

    // MALFORMED_FUNCTION_CALL -> error event tool_call_malformed + [DONE]
    let malformed_sse =
        b"data: {\"response\":{\"candidates\":[{\"finishReason\":\"MALFORMED_FUNCTION_CALL\"}]}}\n\n";
    let malformed_frames = run_sse_bytes(malformed_sse, true, 16);
    assert_eq!(malformed_frames.len(), 2);
    assert!(malformed_frames[0].contains("tool_call_malformed"));
    assert_eq!(malformed_frames[1], "data: [DONE]\n\n");
    let malformed_err = translate_response(malformed_sse).unwrap_err();
    assert_eq!(malformed_err.code, "tool_call_malformed");

    // Mid-stream JSON error -> sanitized error event + [DONE] (never echoes upstream text)
    let mid_err_sse = concat!(
        "data: {\"response\":{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"hi\"}]}}]}}\n\n",
        "data: {\"error\":{\"code\":503,\"status\":\"UNAVAILABLE\",\"message\":\"upstream busy\"}}\n\n"
    );
    let err_frames = run_sse_bytes(mid_err_sse.as_bytes(), false, 16);
    assert!(
        err_frames
            .iter()
            .any(|f| f.contains("UNAVAILABLE") && f.contains("upstream stream error"))
    );
    assert!(!err_frames.iter().any(|f| f.contains("upstream busy")));
    assert_eq!(
        err_frames
            .iter()
            .filter(|f| f.as_str() == "data: [DONE]\n\n")
            .count(),
        1
    );
    let agg_err = translate_response(mid_err_sse.as_bytes()).unwrap_err();
    assert_eq!(agg_err.code, "UNAVAILABLE");
    assert_eq!(agg_err.message, "upstream stream error");

    // Cut-short stream (no finishReason before EOF) -> upstream_truncated + [DONE]
    let truncated_sse =
        b"data: {\"response\":{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"partial\"}]}}]}}\n\n";
    let trunc_frames = run_sse_bytes(truncated_sse, false, 7);
    assert!(trunc_frames.iter().any(|f| f.contains("upstream_truncated")));
    assert_eq!(
        trunc_frames
            .iter()
            .filter(|f| f.as_str() == "data: [DONE]\n\n")
            .count(),
        1
    );
    let trunc_err = translate_response(truncated_sse).unwrap_err();
    assert_eq!(trunc_err.code, "upstream_truncated");
}

#[test]
fn reply_utf8_and_framing_split_across_reads_and_large_chunking() {
    let big_prefix = "a".repeat(CHUNK_SIZE_BYTES - 1);
    let sse = format!(
        "data: {{\"response\":{{\"candidates\":[{{\"content\":{{\"parts\":[{{\"text\":\"{big_prefix}😀—tail\"}}]}},\"finishReason\":\"STOP\"}}]}}}}\n\n"
    );
    // Feed 1 byte at a time so multi-byte UTF-8 and SSE lines split across reads
    let frames = run_sse_bytes(sse.as_bytes(), false, 1);
    let chunks = parse_openai_sse_chunks(&frames);
    let pieces: Vec<&str> = chunks
        .iter()
        .filter_map(|c| c["choices"].get(0)?.get("delta")?.get("content")?.as_str())
        .collect();
    assert_eq!(pieces.len(), 2);
    assert_eq!(pieces[0], big_prefix);
    assert_eq!(pieces[1], "😀—tail");
}

#[test]
fn reply_shared_text_and_reasoning_cap_and_tool_limits() {
    // 1. Shared 2 MiB cap between thought and text
    let half_plus = "x".repeat(MAX_TEXT_BYTES / 2 + 1);
    let mut tr = StreamTranslator::new(false);
    let f1 = tr.push_event(
        None,
        &json!({
            "response": {
                "candidates": [{"content": {"parts": [{"thought": true, "text": half_plus}]}}]
            }
        })
        .to_string(),
    );
    assert!(!f1.is_empty());
    assert!(!tr.is_finished());

    let f2 = tr.push_event(
        None,
        &json!({
            "response": {
                "candidates": [{"content": {"parts": [{"text": half_plus}]}}]
            }
        })
        .to_string(),
    );
    assert!(tr.is_finished());
    assert!(f2.iter().any(|f| f.contains("text_too_large")));
    assert_eq!(f2.last().map(String::as_str), Some("data: [DONE]\n\n"));
    assert!(tr.finish().is_empty());

    // Non-streaming also enforces shared cap
    let combined_sse = format!(
        "data: {}\n\ndata: {}\n\n",
        json!({"response": {"candidates": [{"content": {"parts": [{"thought": true, "text": half_plus}]}}]}}),
        json!({"response": {"candidates": [{"content": {"parts": [{"text": half_plus}]}, "finishReason": "STOP"}]}})
    );
    let err = translate_response(combined_sse.as_bytes()).unwrap_err();
    assert_eq!(err.code, "text_too_large");

    // 2. MAX_TOOL_CALLS (64)
    let mut tr_tools = StreamTranslator::new(false);
    for i in 0..MAX_TOOL_CALLS {
        let frames = tr_tools.push_event(
            None,
            &json!({
                "response": {
                    "candidates": [{"content": {"parts": [{"functionCall": {"name": "ping", "args": {"i": i}, "id": format!("c{i}")}}]}}]
                }
            })
            .to_string(),
        );
        assert!(!frames.is_empty());
        assert!(!tr_tools.is_finished());
    }
    let overflow = tr_tools.push_event(
        None,
        &json!({
            "response": {
                "candidates": [{"content": {"parts": [{"functionCall": {"name": "ping", "args": {}, "id": "c64"}}]}}]
            }
        })
        .to_string(),
    );
    assert!(tr_tools.is_finished());
    assert!(overflow.iter().any(|f| f.contains("too_many_tool_calls")));
    assert_eq!(overflow.last().map(String::as_str), Some("data: [DONE]\n\n"));

    // 3. MAX_TOOL_ARGUMENT_BYTES (2 MiB)
    let mut tr_args = StreamTranslator::new(false);
    let huge_arg = "z".repeat(MAX_TOOL_ARGUMENT_BYTES + 1);
    let arg_overflow = tr_args.push_event(
        None,
        &json!({
            "response": {
                "candidates": [{"content": {"parts": [{"functionCall": {"name": "big", "args": {"v": huge_arg}, "id": "c0"}}]}}]
            }
        })
        .to_string(),
    );
    assert!(tr_args.is_finished());
    assert!(arg_overflow.iter().any(|f| f.contains("arguments_too_large")));
    assert_eq!(arg_overflow.last().map(String::as_str), Some("data: [DONE]\n\n"));
}

#[test]
fn review_b_fixes_b1_s2_s3_and_n1_translator_invariants() {
    // B1 + S2: mid-stream JSON error, raw `event: error`, and `event: error` with flat JSON never echo secrets
    let canary_proj = "proj-canary-998877";
    let canary_email = "canary@example.com";
    let canary_link = "https://accounts.google.com/verify?t=secret";

    let mut tr_raw = StreamTranslator::new(false);
    let raw_frames = tr_raw.push_event(
        Some("error"),
        &format!("Project {canary_proj} for {canary_email} at {canary_link}"),
    );
    assert!(tr_raw.is_finished());
    assert_eq!(raw_frames.len(), 2);
    assert!(raw_frames[0].contains("upstream stream error"));
    assert_eq!(raw_frames[1], "data: [DONE]\n\n");
    for leak in [canary_proj, canary_email, canary_link] {
        assert!(!raw_frames[0].contains(leak));
    }

    let mut tr_flat = StreamTranslator::new(false);
    let flat_frames = tr_flat.push_event(
        Some("error"),
        &json!({
            "code": 500,
            "status": "INTERNAL",
            "message": format!("Project {canary_proj} {canary_email} {canary_link}")
        })
        .to_string(),
    );
    assert!(tr_flat.is_finished());
    assert_eq!(flat_frames.len(), 2);
    assert!(flat_frames[0].contains("\"INTERNAL\""));
    assert!(flat_frames[0].contains("upstream stream error"));
    assert_eq!(flat_frames[1], "data: [DONE]\n\n");
    for leak in [canary_proj, canary_email, canary_link] {
        assert!(!flat_frames[0].contains(leak));
    }

    let mut agg = ResponseAggregator::new();
    let agg_err = agg
        .push_event(
            Some("error"),
            r#"{"arbitrary":"shape","secret":"proj-canary-998877"}"#,
        )
        .unwrap_err();
    assert!(agg.is_finished());
    assert_eq!(agg_err.code, "upstream_error");
    assert_eq!(agg_err.message, "upstream stream error");

    // S3: `functionCall.args` null or non-object normalizes to `{}` so round-2 replay succeeds
    for bad_args in [json!(null), json!("raw-string"), json!([1, 2])] {
        let sse = format!(
            "data: {}\n\n",
            json!({
                "response": {
                    "candidates": [{
                        "content": {
                            "role": "model",
                            "parts": [{"functionCall": {"name": "get_time", "args": bad_args, "id": "call_null_args"}}]
                        },
                        "finishReason": "STOP"
                    }]
                }
            })
        );
        let frames = run_sse_bytes(sse.as_bytes(), false, 32);
        let chunks = parse_openai_sse_chunks(&frames);
        let streamed_args = chunks
            .iter()
            .find_map(|c| {
                c["choices"].get(0)?["delta"].get("tool_calls")?[0]["function"]["arguments"].as_str()
            })
            .unwrap();
        assert_eq!(streamed_args, "{}");

        let reply = translate_response(sse.as_bytes()).unwrap();
        let assistant_msg = &reply["choices"][0]["message"];
        assert_eq!(assistant_msg["tool_calls"][0]["function"]["arguments"], "{}");

        let round2 = json!({
            "messages": [
                {"role": "user", "content": "Time?"},
                assistant_msg,
                {"role": "tool", "tool_call_id": "call_null_args", "content": "12:00"}
            ]
        });
        translate_request(&round2, &gemini_model()).unwrap();
    }

    // N1: `ThinkingOutputMode::Omit` omits `thinkingConfig` and hides `reasoning_content` in stream & non-stream
    let req = json!({
        "messages": [{"role": "user", "content": "Hi"}],
        "max_tokens": 100
    });
    let omitted_req =
        translate_request_with_thinking(&req, &gemini_model(), ThinkingOutputMode::Omit).unwrap();
    assert!(
        omitted_req.body["generationConfig"]
            .get("thinkingConfig")
            .is_none()
    );

    let thought_sse = "data: {\"response\":{\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"thought\":true,\"text\":\"secret thought\"},{\"text\":\"final\"}]},\"finishReason\":\"STOP\"}]}}\n\n";
    let mut dec = SseFrameDecoder::new();
    let mut tr_omit = StreamTranslator::new(false).with_thinking(ThinkingOutputMode::Omit);
    let mut frames_omit = Vec::new();
    for (ev, data) in dec.push_bytes(thought_sse.as_bytes()).expect("valid SSE") {
        frames_omit.extend(tr_omit.push_event(ev.as_deref(), &data));
    }
    let chunks_omit = parse_openai_sse_chunks(&frames_omit);
    assert!(chunks_omit.iter().all(|c| {
        c["choices"]
            .get(0)
            .and_then(|ch| ch["delta"].get("reasoning_content"))
            .is_none()
    }));
    let text_omit: String = chunks_omit
        .iter()
        .filter_map(|c| c["choices"].get(0)?.get("delta")?.get("content")?.as_str())
        .collect();
    assert_eq!(text_omit, "final");

    let agg_omit =
        translate_response_with_options(thought_sse.as_bytes(), None, 0, ThinkingOutputMode::Omit).unwrap();
    assert!(
        agg_omit["choices"][0]["message"]
            .get("reasoning_content")
            .is_none()
    );
    assert_eq!(agg_omit["choices"][0]["message"]["content"], "final");
}

#[test]
fn gemini_foreign_single_tool_call_gets_signature_placeholder() {
    let req = json!({
        "messages": [
            {"role": "user", "content": "Weather in Berlin?"},
            {
                "role": "assistant",
                "content": "Checking.",
                "tool_calls": [{
                    "id": "toolu_01ForeignSingle",
                    "type": "function",
                    "function": {"name": "get_weather", "arguments": "{\"city\":\"Berlin\"}"}
                }]
            },
            {"role": "tool", "tool_call_id": "toolu_01ForeignSingle", "content": "{\"temp\":\"14C\"}"}
        ]
    });

    let t = translate_request(&req, &gemini_model()).unwrap();
    let contents = t.body["contents"].as_array().unwrap();
    assert_eq!(contents.len(), 3);
    assert_eq!(
        contents[1]["parts"],
        json!([
            {"text": "Checking."},
            {
                "functionCall": {"name": "get_weather", "args": {"city": "Berlin"}, "id": "toolu_01ForeignSingle"},
                "thoughtSignature": "skip_thought_signature_validator"
            }
        ])
    );
    assert_eq!(
        contents[2]["parts"],
        json!([
            {
                "functionResponse": {
                    "name": "get_weather",
                    "id": "toolu_01ForeignSingle",
                    "response": {"temp": "14C"}
                }
            }
        ])
    );
}

#[test]
fn gemini_foreign_parallel_tool_calls_place_placeholder_on_first_only() {
    let req = json!({
        "messages": [
            {"role": "user", "content": "Weather in Tokyo and Paris?"},
            {
                "role": "assistant",
                "content": "Checking both.",
                "tool_calls": [
                    {
                        "id": "toolu_01ForeignFirst",
                        "type": "function",
                        "function": {"name": "get_weather", "arguments": "{\"city\":\"Tokyo\"}"}
                    },
                    {
                        "id": "toolu_02ForeignSecond",
                        "type": "function",
                        "function": {"name": "get_weather", "arguments": "{\"city\":\"Paris\"}"}
                    }
                ]
            },
            {"role": "tool", "tool_call_id": "toolu_01ForeignFirst", "content": "{\"temp\":\"22C\"}"},
            {"role": "tool", "tool_call_id": "toolu_02ForeignSecond", "content": "{\"temp\":\"18C\"}"}
        ]
    });

    let t = translate_request(&req, &gemini_model()).unwrap();
    let parts = t.body["contents"][1]["parts"].as_array().unwrap();
    assert_eq!(parts.len(), 3);
    assert_eq!(parts[0], json!({"text": "Checking both."}));
    assert_eq!(parts[1]["thoughtSignature"], "skip_thought_signature_validator");
    assert_eq!(parts[1]["functionCall"]["id"], "toolu_01ForeignFirst");
    assert!(parts[2].get("thoughtSignature").is_none());
    assert_eq!(parts[2]["functionCall"]["id"], "toolu_02ForeignSecond");
}

#[test]
fn gemini_foreign_sequential_steps_each_get_placeholder() {
    let req = json!({
        "messages": [
            {"role": "user", "content": "Weather in Tokyo then Paris?"},
            {
                "role": "assistant",
                "tool_calls": [{
                    "id": "toolu_01StepOne",
                    "type": "function",
                    "function": {"name": "get_weather", "arguments": "{\"city\":\"Tokyo\"}"}
                }]
            },
            {"role": "tool", "tool_call_id": "toolu_01StepOne", "content": "{\"temp\":\"22C\"}"},
            {
                "role": "assistant",
                "tool_calls": [{
                    "id": "toolu_02StepTwo",
                    "type": "function",
                    "function": {"name": "get_weather", "arguments": "{\"city\":\"Paris\"}"}
                }]
            },
            {"role": "tool", "tool_call_id": "toolu_02StepTwo", "content": "{\"temp\":\"18C\"}"}
        ]
    });

    let t = translate_request(&req, &gemini_model()).unwrap();
    let contents = t.body["contents"].as_array().unwrap();
    assert_eq!(contents.len(), 5);
    assert_eq!(
        contents[1]["parts"],
        json!([{
            "functionCall": {"name": "get_weather", "args": {"city": "Tokyo"}, "id": "toolu_01StepOne"},
            "thoughtSignature": "skip_thought_signature_validator"
        }])
    );
    assert_eq!(
        contents[3]["parts"],
        json!([{
            "functionCall": {"name": "get_weather", "args": {"city": "Paris"}, "id": "toolu_02StepTwo"},
            "thoughtSignature": "skip_thought_signature_validator"
        }])
    );
}

#[test]
fn gemini_signed_parallel_tool_calls_keep_real_signature_only() {
    let sig = "EqoBCqcBAVjVB3v6cW67rMSkyqxG5gUFsyeAGTwiTGe+cK7EVqVNffxT5g8CgVDgH8ilaMerNzEQb2ubfPY0cKJxu828eD9NkmVhBRg75d6AohqyfVAURTLgN8SU//zB4lTh0wrVNiobUf10Mud/UcOhk40TJ+rQ3JOPLb2S4CZ4wNDXfrSGKDJZxh1pu4KQcNhBgDqdLaqfwthiSlUQ/AnXISvCi6fdDOh4EPQ=";
    let encoded_first = encode_tool_call_id("call_signed_first", Some(sig));

    let req = json!({
        "messages": [
            {"role": "user", "content": "Weather in Tokyo and Paris?"},
            {
                "role": "assistant",
                "tool_calls": [
                    {
                        "id": encoded_first,
                        "type": "function",
                        "function": {"name": "get_weather", "arguments": "{\"city\":\"Tokyo\"}"}
                    },
                    {
                        "id": "call_bare_second",
                        "type": "function",
                        "function": {"name": "get_weather", "arguments": "{\"city\":\"Paris\"}"}
                    }
                ]
            },
            {"role": "tool", "tool_call_id": encoded_first, "content": "{\"temp\":\"22C\"}"},
            {"role": "tool", "tool_call_id": "call_bare_second", "content": "{\"temp\":\"18C\"}"}
        ]
    });

    let t = translate_request(&req, &gemini_model()).unwrap();
    let parts = t.body["contents"][1]["parts"].as_array().unwrap();
    assert_eq!(parts.len(), 2);
    assert_eq!(parts[0]["thoughtSignature"], sig);
    assert_eq!(parts[0]["functionCall"]["id"], "call_signed_first");
    assert!(parts[1].get("thoughtSignature").is_none());
    assert_eq!(parts[1]["functionCall"]["id"], "call_bare_second");
}

#[test]
fn claude_foreign_tool_call_omits_signature_placeholder() {
    let req = json!({
        "messages": [
            {"role": "user", "content": "Weather in Berlin?"},
            {
                "role": "assistant",
                "tool_calls": [{
                    "id": "toolu_01ForeignClaude",
                    "type": "function",
                    "function": {"name": "get_weather", "arguments": "{\"city\":\"Berlin\"}"}
                }]
            },
            {"role": "tool", "tool_call_id": "toolu_01ForeignClaude", "content": "{\"temp\":\"14C\"}"}
        ]
    });

    let t = translate_request(&req, &claude_model()).unwrap();
    let parts = t.body["contents"][1]["parts"].as_array().unwrap();
    assert_eq!(parts.len(), 1);
    assert!(parts[0].get("thoughtSignature").is_none());
    assert_eq!(
        parts[0],
        json!({
            "functionCall": {"name": "get_weather", "args": {"city": "Berlin"}, "id": "toolu_01ForeignClaude"}
        })
    );
}
