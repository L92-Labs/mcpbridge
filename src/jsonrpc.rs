use serde_json::Value;

pub fn is_request(v: &Value) -> bool {
    v.get("method").is_some() && v.get("id").is_some()
}

pub fn is_notification(v: &Value) -> bool {
    v.get("method").is_some() && v.get("id").is_none()
}

pub fn is_response(v: &Value) -> bool {
    v.get("method").is_none() && v.get("id").is_some()
}

/// Canonical string key for a JSON-RPC id (string or number safe).
pub fn id_key(v: &Value) -> Option<String> {
    v.get("id").map(id_to_key)
}

pub fn id_to_key(i: &Value) -> String {
    match i {
        Value::String(s) => format!("s:{s}"),
        Value::Number(n) => format!("n:{n}"),
        other => format!("o:{other}"),
    }
}

pub fn error_response(id: Value, code: i64, message: &str) -> Value {
    serde_json::json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": { "code": code, "message": message }
    })
}

pub fn method_name<'a>(v: &'a Value) -> Option<&'a str> {
    v.get("method").and_then(|m| m.as_str())
}

pub fn progress_token<'a>(v: &'a Value) -> Option<&'a Value> {
    v.get("params")
        .and_then(|p| p.get("_meta"))
        .and_then(|m| m.get("progressToken"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_envelopes() {
        let req = serde_json::json!({"jsonrpc":"2.0","id":1,"method":"ping"});
        let notif = serde_json::json!({"jsonrpc":"2.0","method":"notify"});
        let resp = serde_json::json!({"jsonrpc":"2.0","id":1,"result":{}});
        let err = serde_json::json!({"jsonrpc":"2.0","id":1,"error":{"code":-1,"message":"x"}});
        assert!(is_request(&req));
        assert!(is_notification(&notif));
        assert!(!is_notification(&req));
        assert!(is_response(&resp));
        assert!(is_response(&err));
        assert!(!is_response(&req));
        assert!(!is_response(&notif));
        // id without method is a response, never a request; method without
        // id is a notification, never a request.
        let bare_id = serde_json::json!({"id": 1});
        assert!(!is_request(&bare_id));
        assert!(is_response(&bare_id));
        let bare_method = serde_json::json!({"method":"x","params":{}});
        assert!(!is_request(&bare_method));
    }

    #[test]
    fn id_keys_are_canonical_and_distinct() {
        assert_eq!(id_to_key(&Value::String("a".into())), "s:a");
        assert_eq!(id_to_key(&serde_json::json!(1)), "n:1");
        assert_ne!(
            id_to_key(&Value::String("1".into())),
            id_to_key(&serde_json::json!(1))
        );
        let v = serde_json::json!({"id": 42});
        assert_eq!(id_key(&v).unwrap(), "n:42");
        assert_eq!(id_key(&serde_json::json!({"method":"x"})), None);
    }

    #[test]
    fn error_response_shape() {
        let e = error_response(Value::Null, -32602, "nope");
        assert_eq!(e["error"]["code"], -32602);
        assert_eq!(e["error"]["message"], "nope");
        assert_eq!(e["jsonrpc"], "2.0");
    }

    #[test]
    fn progress_token_found() {
        let v = serde_json::json!({"params": {"_meta": {"progressToken": 7}}});
        assert_eq!(progress_token(&v), Some(&serde_json::json!(7)));
        assert_eq!(progress_token(&serde_json::json!({"params": {}})), None);
    }
}
