// Tool-level interception: --toolPrefix renames tools on tools/list and
// un-renames tools/call; --tools filters what is exposed.
use crate::jsonrpc;
use serde_json::Value;
use std::collections::HashSet;

#[derive(Default)]
pub struct Intercept {
    prefix: Option<String>,
    allow: Option<HashSet<String>>,
}

impl Intercept {
    pub fn from_cfg(cfg: &crate::args::Cfg) -> Intercept {
        Intercept {
            prefix: cfg.tool_prefix.clone(),
            allow: cfg
                .tools
                .clone()
                .map(|t| t.into_iter().collect::<HashSet<_>>()),
        }
    }

    pub fn is_noop(&self) -> bool {
        self.prefix.is_none() && self.allow.is_none()
    }

    /// Apply to a client -> backend message. Err(error response to send back
    /// to the client) when the call must not reach the backend.
    pub fn to_server(&self, msg: &mut Value) -> Result<(), Value> {
        if self.is_noop() {
            return Ok(());
        }
        if jsonrpc::is_request(msg) && msg["method"] == "tools/call" {
            let Some(id) = msg.get("id").cloned() else {
                return Ok(());
            };
            let name = msg
                .pointer("/params/name")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string();
            let stripped = match &self.prefix {
                Some(p) => match name.strip_prefix(p.as_str()) {
                    Some(s) => s.to_string(),
                    None => {
                        return Err(jsonrpc::error_response(
                            id,
                            -32602,
                            &format!("Unknown tool: {name}"),
                        ))
                    }
                },
                None => name.clone(),
            };
            if let Some(allow) = &self.allow {
                if !allow.contains(&stripped) {
                    return Err(jsonrpc::error_response(
                        id,
                        -32602,
                        &format!("Unknown tool: {name}"),
                    ));
                }
            }
            msg["params"]["name"] = Value::String(stripped);
        }
        Ok(())
    }

    /// Apply to a backend -> client message (tools/list rewriting).
    pub fn to_client(&self, msg: &mut Value) {
        if self.is_noop() {
            return;
        }
        if !jsonrpc::is_response(msg) {
            return;
        }
        let Some(tools) = msg
            .pointer_mut("/result/tools")
            .and_then(|t| t.as_array_mut())
        else {
            return;
        };
        let mut kept = Vec::with_capacity(tools.len());
        for mut t in tools.drain(..) {
            let Some(name) = t.get("name").and_then(|n| n.as_str()).map(str::to_string) else {
                continue;
            };
            if let Some(allow) = &self.allow {
                if !allow.contains(&name) {
                    continue;
                }
            }
            if let Some(p) = &self.prefix {
                t["name"] = Value::String(format!("{p}{name}"));
            }
            kept.push(t);
        }
        *tools = kept;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn ic(prefix: Option<&str>, allow: Option<Vec<&str>>) -> Intercept {
        Intercept {
            prefix: prefix.map(str::to_string),
            allow: allow.map(|a| a.into_iter().map(str::to_string).collect()),
        }
    }

    #[test]
    fn default_is_noop() {
        assert!(Intercept::default().is_noop());
        assert!(!ic(Some("p_"), None).is_noop());
        assert!(!ic(None, Some(vec!["a"])).is_noop());
    }

    #[test]
    fn noop_passes_through() {
        let mut m = json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"weird"}});
        let i = Intercept::default();
        assert!(i.to_server(&mut m).is_ok());
        assert_eq!(m.pointer("/params/name").unwrap(), "weird");
    }

    #[test]
    fn prefix_stripped_on_call_and_added_on_list() {
        let i = ic(Some("gh_"), None);
        let mut call =
            json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"gh_search"}});
        i.to_server(&mut call).unwrap();
        assert_eq!(call.pointer("/params/name").unwrap(), "search");

        let mut list =
            json!({"jsonrpc":"2.0","id":2,"result":{"tools":[{"name":"search"},{"name":"other"}]}});
        i.to_client(&mut list);
        let names: Vec<&str> = list
            .pointer("/result/tools")
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, vec!["gh_search", "gh_other"]);
    }

    #[test]
    fn unprefixed_call_is_refused() {
        let i = ic(Some("gh_"), None);
        let mut m =
            json!({"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"search"}});
        let err = i.to_server(&mut m).unwrap_err();
        assert_eq!(err["error"]["code"], -32602);
        assert_eq!(err["id"], 5);
    }

    #[test]
    fn allowlist_filters_lists_and_calls() {
        let i = ic(None, Some(vec!["alpha"]));
        let mut list =
            json!({"jsonrpc":"2.0","id":1,"result":{"tools":[{"name":"alpha"},{"name":"beta"}]}});
        i.to_client(&mut list);
        let names: Vec<&str> = list
            .pointer("/result/tools")
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, vec!["alpha"]);

        let mut call =
            json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"beta"}});
        assert!(i.to_server(&mut call).is_err());
        let mut ok =
            json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"alpha"}});
        assert!(i.to_server(&mut ok).is_ok());
    }

    #[test]
    fn non_list_responses_untouched() {
        let i = ic(Some("p_"), None);
        let mut m = json!({"jsonrpc":"2.0","id":1,"result":{"content":[]}});
        i.to_client(&mut m);
        assert!(m.pointer("/result/tools").is_none());
    }
}
