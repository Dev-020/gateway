//! Shared reasoning-effort parsing, level-id splitting, step-down, and traffic metadata.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Canonical effort levels in ascending order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum EffortLevel {
    Low,
    Medium,
    High,
    XHigh,
    Max,
}

impl EffortLevel {
    /// All canonical levels in ascending order.
    pub const ALL: [EffortLevel; 5] = [Self::Low, Self::Medium, Self::High, Self::XHigh, Self::Max];

    /// Lower-case wire name of this level.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
            Self::XHigh => "xhigh",
            Self::Max => "max",
        }
    }

    /// Parse a canonical level suffix (exact lower case).
    pub fn parse_id_suffix(s: &str) -> Option<Self> {
        match s {
            "low" => Some(Self::Low),
            "medium" => Some(Self::Medium),
            "high" => Some(Self::High),
            "xhigh" => Some(Self::XHigh),
            "max" => Some(Self::Max),
            _ => None,
        }
    }
}

/// Words accepted in top-level `reasoning_effort` (for error messages).
pub const ACCEPTED_EFFORT_WORDS: &str = "low, medium, high, xhigh, max, none, minimal, off";

/// Parse an app's top-level `reasoning_effort` field.
///
/// - Absent, `null`, or `""` returns `Ok(None)`.
/// - Canonical levels (`low`, `medium`, `high`, `xhigh`, `max`) map to themselves.
/// - `none`, `minimal`, and `off` count as the app's level and normalize to `low`.
/// - Anything else (including non-strings or wrong case) returns an error naming the accepted words.
pub fn parse_app_effort(val: Option<&Value>) -> Result<Option<(EffortLevel, String)>, String> {
    let Some(val) = val else {
        return Ok(None);
    };
    if val.is_null() {
        return Ok(None);
    }
    let Some(s) = val.as_str() else {
        return Err(format!(
            "Field 'reasoning_effort' must be a string; expected one of: {ACCEPTED_EFFORT_WORDS}"
        ));
    };
    if s.is_empty() {
        return Ok(None);
    }
    let level = match s {
        "low" => EffortLevel::Low,
        "medium" => EffortLevel::Medium,
        "high" => EffortLevel::High,
        "xhigh" => EffortLevel::XHigh,
        "max" => EffortLevel::Max,
        "none" | "minimal" | "off" => EffortLevel::Low,
        other => {
            return Err(format!(
                "Invalid 'reasoning_effort' value '{other}'; expected one of: {ACCEPTED_EFFORT_WORDS}"
            ));
        }
    };
    Ok(Some((level, s.to_string())))
}

/// Split `<model>-<level>` when `<model>` is non-empty and `<level>` is one of the canonical names.
pub fn split_level_id(id: &str) -> Option<(&str, EffortLevel)> {
    let (base, suffix) = id.rsplit_once('-')?;
    if base.is_empty() {
        return None;
    }
    let level = EffortLevel::parse_id_suffix(suffix)?;
    Some((base, level))
}

/// Pick the highest supported level at or below `desired`; if none, the lowest supported above.
pub fn step_down(desired: EffortLevel, supported: &[EffortLevel]) -> Option<EffortLevel> {
    if supported.is_empty() {
        return None;
    }
    supported
        .iter()
        .copied()
        .filter(|&l| l <= desired)
        .max()
        .or_else(|| supported.iter().copied().filter(|&l| l > desired).min())
}

/// Optional reasoning-effort fields recorded on a provider attempt.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EffortRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort_from: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort_asked: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort_in_id: Option<String>,
}

impl EffortRecord {
    pub fn is_empty(&self) -> bool {
        self.effort.is_none()
            && self.effort_from.is_none()
            && self.effort_asked.is_none()
            && self.effort_in_id.is_none()
    }
}

/// Resolve the final effort to send and the traffic-log metadata from app and model-id inputs.
///
/// Returns `(sent_level, effort_record)`.
pub fn resolve_effort(
    app: Option<(EffortLevel, &str)>,
    id_level: Option<EffortLevel>,
    supported: &[EffortLevel],
) -> (Option<EffortLevel>, EffortRecord) {
    let (target, source_label, asked_word, id_level_input) = match (app, id_level) {
        (Some((app_level, raw)), Some(idl)) => (app_level, "app", raw.to_string(), Some((idl, app_level))),
        (Some((app_level, raw)), None) => (app_level, "app", raw.to_string(), None),
        (None, Some(idl)) => (idl, "model id", idl.as_str().to_string(), None),
        (None, None) => return (None, EffortRecord::default()),
    };

    let sent = step_down(target, supported);
    let effort_asked = match sent {
        Some(s) if s.as_str() == asked_word => None,
        _ => Some(asked_word),
    };
    let effort_in_id = id_level_input.and_then(|(idl, app_level)| {
        let different = match sent {
            Some(s) => idl != s,
            None => idl != app_level,
        };
        different.then(|| idl.as_str().to_string())
    });
    let rec = EffortRecord {
        effort: sent.map(|s| s.as_str().to_string()),
        effort_from: Some(source_label.to_string()),
        effort_asked,
        effort_in_id,
    };
    (sent, rec)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parse_app_effort_handles_absent_empty_accepted_and_invalid() {
        assert_eq!(parse_app_effort(None).unwrap(), None);
        assert_eq!(parse_app_effort(Some(&Value::Null)).unwrap(), None);
        assert_eq!(parse_app_effort(Some(&json!(""))).unwrap(), None);
        for (raw, expected) in [
            ("low", EffortLevel::Low),
            ("medium", EffortLevel::Medium),
            ("high", EffortLevel::High),
            ("xhigh", EffortLevel::XHigh),
            ("max", EffortLevel::Max),
            ("none", EffortLevel::Low),
            ("minimal", EffortLevel::Low),
            ("off", EffortLevel::Low),
        ] {
            assert_eq!(
                parse_app_effort(Some(&json!(raw))).unwrap(),
                Some((expected, raw.to_string()))
            );
        }
        for bad in [json!("HIGH"), json!("ultra"), json!(3), json!(true), json!({})] {
            let err = parse_app_effort(Some(&bad)).unwrap_err();
            for word in ["low", "medium", "high", "xhigh", "max", "none", "minimal", "off"] {
                assert!(err.contains(word), "error missing {word}: {err}");
            }
        }
    }

    #[test]
    fn split_and_step_down_cover_both_directions() {
        assert_eq!(
            split_level_id("claude-opus-5-5-high"),
            Some(("claude-opus-5-5", EffortLevel::High))
        );
        assert_eq!(split_level_id("claude-opus-5-5"), None);
        assert_eq!(split_level_id("-high"), None);

        let opus46 = [
            EffortLevel::Low,
            EffortLevel::Medium,
            EffortLevel::High,
            EffortLevel::Max,
        ];
        assert_eq!(step_down(EffortLevel::XHigh, &opus46), Some(EffortLevel::High));
        assert_eq!(step_down(EffortLevel::Max, &opus46), Some(EffortLevel::Max));

        let high_only = [EffortLevel::High, EffortLevel::Max];
        assert_eq!(step_down(EffortLevel::Low, &high_only), Some(EffortLevel::High));
        assert_eq!(step_down(EffortLevel::Max, &[]), None);
    }
}
