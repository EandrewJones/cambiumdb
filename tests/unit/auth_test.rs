use cambiumdb_server::auth::policy::{
    extract_bearer_token, parse_client_policies, AuthConfig, ClientPolicy, SecretResolver,
};

// --- Cycle 1: ClientPolicy struct and JSON parsing ---

#[test]
fn test_parse_client_policies_from_json() {
    let json = r#"[
        {
            "name": "agent",
            "key_env": "AUTH_KEY_AGENT",
            "allowed_prefixes": ["agents/"],
            "max_write_size": 65536,
            "allowed_operations": ["read", "write"],
            "rate_limit_rps": 100
        }
    ]"#;

    let policies = parse_client_policies(json).unwrap();
    assert_eq!(policies.len(), 1);

    let p = &policies[0];
    assert_eq!(p.name, "agent");
    assert_eq!(p.key_env, "AUTH_KEY_AGENT");
    assert_eq!(p.allowed_prefixes, vec!["agents/"]);
    assert_eq!(p.max_write_size, Some(65536));
    assert_eq!(p.allowed_operations, vec!["read", "write"]);
    assert_eq!(p.rate_limit_rps, Some(100));
}

#[test]
fn test_parse_optional_fields_default() {
    let json = r#"[{"name": "admin", "key_env": "AUTH_KEY_ADMIN"}]"#;
    let policies = parse_client_policies(json).unwrap();
    let p = &policies[0];

    assert!(p.allowed_prefixes.is_empty());
    assert_eq!(p.max_write_size, None);
    assert!(p.allowed_operations.is_empty());
    assert_eq!(p.rate_limit_rps, None);
}

#[test]
fn test_parse_empty_array() {
    let policies = parse_client_policies("[]").unwrap();
    assert!(policies.is_empty());
}

#[test]
fn test_parse_invalid_json() {
    assert!(parse_client_policies("not json").is_err());
    assert!(parse_client_policies("{\"name\": 123}").is_err());
}

#[test]
fn test_key_env_resolved_from_env() {
    let json =
        r#"[{"name": "agent", "key_env": "AUTH_KEY_AGENT", "allowed_prefixes": ["agents/"]}]"#;
    let policies = parse_client_policies(json).unwrap();

    let auth = AuthConfig::from_client_policies_with_env(&policies, |name| {
        if name == "AUTH_KEY_AGENT" {
            Some("my-secret-key".to_string())
        } else {
            None
        }
    });

    let result = auth.authenticate("my-secret-key");
    assert!(result.is_some());
    assert_eq!(result.unwrap().name, "agent");
    assert_eq!(result.unwrap().allowed_prefixes, vec!["agents/"]);
}

// --- Cycle 2: AuthConfig refactored to store ClientPolicy ---

#[test]
fn test_auth_config_from_client_policies() {
    let policies = vec![ClientPolicy {
        name: "test_client".to_string(),
        key_env: "AUTH_KEY_TEST".to_string(),
        allowed_prefixes: vec!["test/".to_string()],
        max_write_size: Some(1024),
        allowed_operations: vec!["read".to_string()],
        rate_limit_rps: None,
    }];

    let auth = AuthConfig::from_client_policies_with_env(&policies, |name| {
        if name == "AUTH_KEY_TEST" {
            Some("secret123".to_string())
        } else {
            None
        }
    });

    let result = auth.authenticate("secret123");
    assert!(result.is_some());
    let p = result.unwrap();
    assert_eq!(p.name, "test_client");
    assert_eq!(p.max_write_size, Some(1024));
}

#[test]
fn test_authenticate_returns_policy() {
    let policies = vec![
        ClientPolicy {
            name: "svc_a".to_string(),
            key_env: "KEY_A".to_string(),
            allowed_prefixes: vec!["a/".to_string()],
            max_write_size: Some(100),
            allowed_operations: vec!["read".to_string(), "write".to_string()],
            rate_limit_rps: None,
        },
        ClientPolicy {
            name: "svc_b".to_string(),
            key_env: "KEY_B".to_string(),
            allowed_prefixes: vec!["b/".to_string()],
            max_write_size: None,
            allowed_operations: vec![],
            rate_limit_rps: None,
        },
    ];

    let auth = AuthConfig::from_client_policies_with_env(&policies, |name| match name {
        "KEY_A" => Some("key_a_secret".to_string()),
        "KEY_B" => Some("key_b_secret".to_string()),
        _ => None,
    });

    let a = auth.authenticate("key_a_secret").unwrap();
    assert_eq!(a.name, "svc_a");
    assert_eq!(a.allowed_prefixes, vec!["a/"]);

    let b = auth.authenticate("key_b_secret").unwrap();
    assert_eq!(b.name, "svc_b");
    assert_eq!(b.max_write_size, None);
}

#[test]
fn test_missing_key_env_skips_client() {
    let policies = vec![ClientPolicy {
        name: "orphan".to_string(),
        key_env: "NONEXISTENT_ENV".to_string(),
        allowed_prefixes: vec![],
        max_write_size: None,
        allowed_operations: vec![],
        rate_limit_rps: None,
    }];

    let auth = AuthConfig::from_client_policies_with_env(&policies, |_| None);
    assert!(auth.is_empty());
}

// Updated existing tests: authenticate now returns Option<&ClientPolicy> (access .name)

#[test]
fn parse_client_keys_from_env() {
    let vars = vec![
        ("AUTH_KEY_TEST_CLIENT".to_string(), "secret123".to_string()),
        ("AUTH_KEY_AGENT".to_string(), "agentkey".to_string()),
        ("UNRELATED_VAR".to_string(), "ignored".to_string()),
    ];

    let config = AuthConfig::from_vars(vars);

    assert!(config.authenticate("secret123").is_some());
    assert_eq!(
        config.authenticate("secret123").unwrap().name,
        "test_client"
    );

    assert!(config.authenticate("agentkey").is_some());
    assert_eq!(config.authenticate("agentkey").unwrap().name, "agent");
}

#[test]
fn key_comparison_is_correct() {
    let vars = vec![("AUTH_KEY_MY_SERVICE".to_string(), "mykey456".to_string())];
    let config = AuthConfig::from_vars(vars);

    let result = config.authenticate("mykey456");
    assert_eq!(result.unwrap().name, "my_service");
}

#[test]
fn bearer_token_extraction() {
    assert_eq!(extract_bearer_token("Bearer abc123"), Some("abc123"));
    assert_eq!(
        extract_bearer_token("Bearer some-long-token-value"),
        Some("some-long-token-value")
    );
    assert_eq!(extract_bearer_token("abc123"), None);
    assert_eq!(extract_bearer_token("Basic abc123"), None);
    assert_eq!(extract_bearer_token(""), None);
    assert_eq!(extract_bearer_token("Bearer"), None);
    assert_eq!(extract_bearer_token("Bearer "), Some(""));
}

#[test]
fn unknown_key_returns_none() {
    let vars = vec![("AUTH_KEY_KNOWN".to_string(), "known-key".to_string())];
    let config = AuthConfig::from_vars(vars);

    assert!(config.authenticate("unknown-key").is_none());
    assert!(config.authenticate("").is_none());
    assert!(config.authenticate("known-ke").is_none());
}

#[test]
fn empty_config_is_empty() {
    let config = AuthConfig::from_vars(Vec::<(String, String)>::new());
    assert!(config.is_empty());
}

#[test]
fn non_auth_vars_dont_count() {
    let vars = vec![("SOME_OTHER_VAR".to_string(), "value".to_string())];
    let config = AuthConfig::from_vars(vars);
    assert!(config.is_empty());
}

// --- Cycle 3: SSM-based key resolution ---

/// Fake secret resolver that returns keys from a lookup table.
struct FakeSecretResolver {
    params: std::collections::HashMap<String, String>,
}

impl FakeSecretResolver {
    fn new(entries: Vec<(&str, &str)>) -> Self {
        Self {
            params: entries
                .into_iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        }
    }
}

#[async_trait::async_trait]
impl SecretResolver for FakeSecretResolver {
    async fn resolve(&self, name: &str) -> Result<Option<String>, String> {
        Ok(self.params.get(name).cloned())
    }
}

#[tokio::test]
async fn test_from_resolver_resolves_keys() {
    let policies = vec![ClientPolicy {
        name: "agents-service".to_string(),
        key_env: "AUTH_KEY_AGENTS".to_string(),
        allowed_prefixes: vec!["agents/".to_string()],
        max_write_size: Some(9437184),
        allowed_operations: vec![],
        rate_limit_rps: None,
    }];

    let resolver = FakeSecretResolver::new(vec![("AUTH_KEY_AGENTS", "super-secret-key")]);

    let auth = AuthConfig::from_resolver(&policies, &resolver).await;

    let result = auth.authenticate("super-secret-key");
    assert!(result.is_some());
    assert_eq!(result.unwrap().name, "agents-service");
    assert_eq!(result.unwrap().allowed_prefixes, vec!["agents/"]);
}

#[tokio::test]
async fn test_from_resolver_missing_parameter_skips_client() {
    let policies = vec![ClientPolicy {
        name: "orphan".to_string(),
        key_env: "AUTH_KEY_MISSING".to_string(),
        allowed_prefixes: vec![],
        max_write_size: None,
        allowed_operations: vec![],
        rate_limit_rps: None,
    }];

    let resolver = FakeSecretResolver::new(vec![]);

    let auth = AuthConfig::from_resolver(&policies, &resolver).await;
    assert!(auth.is_empty());
}

#[tokio::test]
async fn test_from_resolver_multiple_clients() {
    let policies = vec![
        ClientPolicy {
            name: "svc_a".to_string(),
            key_env: "AUTH_KEY_A".to_string(),
            allowed_prefixes: vec!["a/".to_string()],
            max_write_size: None,
            allowed_operations: vec![],
            rate_limit_rps: None,
        },
        ClientPolicy {
            name: "svc_b".to_string(),
            key_env: "AUTH_KEY_B".to_string(),
            allowed_prefixes: vec!["b/".to_string()],
            max_write_size: None,
            allowed_operations: vec![],
            rate_limit_rps: None,
        },
    ];

    let resolver = FakeSecretResolver::new(vec![
        ("AUTH_KEY_A", "key_a_secret"),
        ("AUTH_KEY_B", "key_b_secret"),
    ]);

    let auth = AuthConfig::from_resolver(&policies, &resolver).await;

    let a = auth.authenticate("key_a_secret").unwrap();
    assert_eq!(a.name, "svc_a");

    let b = auth.authenticate("key_b_secret").unwrap();
    assert_eq!(b.name, "svc_b");
}

#[tokio::test]
async fn test_from_resolver_error_skips_client() {
    struct FailingResolver;

    #[async_trait::async_trait]
    impl SecretResolver for FailingResolver {
        async fn resolve(&self, _name: &str) -> Result<Option<String>, String> {
            Err("secret store unavailable".to_string())
        }
    }

    let policies = vec![ClientPolicy {
        name: "failing".to_string(),
        key_env: "AUTH_KEY_FAIL".to_string(),
        allowed_prefixes: vec![],
        max_write_size: None,
        allowed_operations: vec![],
        rate_limit_rps: None,
    }];

    let auth = AuthConfig::from_resolver(&policies, &FailingResolver).await;
    assert!(auth.is_empty());
}

// --- Cycle 4: Path-prefix checking ---

#[test]
fn test_path_matches_prefix() {
    let policy = ClientPolicy {
        name: "test".to_string(),
        key_env: "K".to_string(),
        allowed_prefixes: vec!["agents/".to_string()],
        max_write_size: None,
        allowed_operations: vec![],
        rate_limit_rps: None,
    };
    assert!(policy.is_path_allowed("agents/memory.md"));
}

#[test]
fn test_path_no_match() {
    let policy = ClientPolicy {
        name: "test".to_string(),
        key_env: "K".to_string(),
        allowed_prefixes: vec!["agents/".to_string()],
        max_write_size: None,
        allowed_operations: vec![],
        rate_limit_rps: None,
    };
    assert!(!policy.is_path_allowed("reports/123.json"));
}

#[test]
fn test_path_matches_one_of_multiple_prefixes() {
    let policy = ClientPolicy {
        name: "test".to_string(),
        key_env: "K".to_string(),
        allowed_prefixes: vec!["agents/".to_string(), "shared/".to_string()],
        max_write_size: None,
        allowed_operations: vec![],
        rate_limit_rps: None,
    };
    assert!(policy.is_path_allowed("shared/config.yaml"));
    assert!(policy.is_path_allowed("agents/foo.txt"));
    assert!(!policy.is_path_allowed("other/bar.txt"));
}

#[test]
fn test_empty_prefixes_allows_all() {
    let policy = ClientPolicy {
        name: "admin".to_string(),
        key_env: "K".to_string(),
        allowed_prefixes: vec![],
        max_write_size: None,
        allowed_operations: vec![],
        rate_limit_rps: None,
    };
    assert!(policy.is_path_allowed("anything/goes/here.txt"));
}

#[test]
fn test_path_traversal_blocked() {
    assert!(!ClientPolicy::is_path_safe("../etc/passwd"));
    assert!(!ClientPolicy::is_path_safe("agents/../secrets/key"));
    assert!(!ClientPolicy::is_path_safe(".."));
    assert!(ClientPolicy::is_path_safe("agents/memory.md"));
    assert!(ClientPolicy::is_path_safe("a/b/c"));
}

#[test]
fn test_prefix_must_match_at_start() {
    let policy = ClientPolicy {
        name: "test".to_string(),
        key_env: "K".to_string(),
        allowed_prefixes: vec!["agents/".to_string()],
        max_write_size: None,
        allowed_operations: vec![],
        rate_limit_rps: None,
    };
    assert!(!policy.is_path_allowed("not-agents/foo"));
}

// --- Cycle 4: Operation checking ---

#[test]
fn test_operation_allowed_when_empty() {
    let policy = ClientPolicy {
        name: "test".to_string(),
        key_env: "K".to_string(),
        allowed_prefixes: vec![],
        max_write_size: None,
        allowed_operations: vec![],
        rate_limit_rps: None,
    };
    assert!(policy.is_operation_allowed("read"));
    assert!(policy.is_operation_allowed("write"));
    assert!(policy.is_operation_allowed("delete"));
}

#[test]
fn test_operation_allowed_explicit() {
    let policy = ClientPolicy {
        name: "test".to_string(),
        key_env: "K".to_string(),
        allowed_prefixes: vec![],
        max_write_size: None,
        allowed_operations: vec!["write".to_string(), "invalidate".to_string()],
        rate_limit_rps: None,
    };
    assert!(policy.is_operation_allowed("write"));
    assert!(policy.is_operation_allowed("invalidate"));
}

#[test]
fn test_operation_not_in_list() {
    let policy = ClientPolicy {
        name: "test".to_string(),
        key_env: "K".to_string(),
        allowed_prefixes: vec![],
        max_write_size: None,
        allowed_operations: vec!["read".to_string()],
        rate_limit_rps: None,
    };
    assert!(!policy.is_operation_allowed("delete"));
    assert!(!policy.is_operation_allowed("write"));
}
