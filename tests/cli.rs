mod common;
use assert_cmd::Command;
use predicates::prelude::*;
use std::fs;
#[cfg(unix)]
use std::io::{Read, Write};
#[cfg(unix)]
use std::net::TcpListener;
use std::path::Path;

fn bt_command() -> Command {
    Command::cargo_bin("bt").expect("bt binary")
}

#[test]
fn feedback_rejects_empty_input_and_invalid_context() {
    bt_command()
        .args(["feedback"])
        .write_stdin("  \n")
        .assert()
        .failure()
        .stderr(predicate::str::contains("feedback cannot be empty"));
    bt_command()
        .args(["feedback", "test report", "--context", "[]"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("context must be a JSON object"));
}

fn clear_braintrust_auth_env(cmd: &mut Command) {
    for key in [
        "BRAINTRUST_API_KEY",
        "BRAINTRUST_API_URL",
        "BRAINTRUST_APP_URL",
        "BRAINTRUST_APP_PUBLIC_URL",
        "BRAINTRUST_PROFILE",
        "BRAINTRUST_ORG_NAME",
        "BRAINTRUST_DEFAULT_PROJECT",
    ] {
        cmd.env_remove(key);
    }
}

/// Setup, managed run, and import resolve a Braintrust credential and org
/// before writing a route, so those tests supply a synthetic one rather than
/// depending on whatever auth the ambient environment happens to carry.
/// Auth leases always look up the organization (its ID is required for
/// attachment uploads), even with an explicit API URL, so point the app URL at
/// a local login endpoint instead of a live app.
fn bt_trace_command(config_home: &Path, profile: &str, org: &str) -> Command {
    write_trace_auth_store(config_home, &[(profile, org)]);
    write_profile_secrets(config_home, &[profile]);
    let mut cmd = bt_command();
    clear_braintrust_auth_env(&mut cmd);
    cmd.env("XDG_CONFIG_HOME", config_home)
        .env("BRAINTRUST_PROFILE", profile)
        .env("BRAINTRUST_API_URL", "http://127.0.0.1:1")
        .env("BRAINTRUST_ORG_NAME", org);
    cmd
}

/// Like [`write_auth_store`], but the profiles belong to the local
/// [`trace_login_app_url`], as `bt login --app-url` would save them.
fn write_trace_auth_store(config_home: &Path, profiles: &[(&str, &str)]) {
    let auth_dir = config_home.join("bt");
    fs::create_dir_all(&auth_dir).expect("create auth dir");
    let profiles: serde_json::Map<String, serde_json::Value> = profiles
        .iter()
        .map(|(profile, org)| {
            (
                profile.to_string(),
                serde_json::json!({
                    "auth_kind": "api_key",
                    "org_name": org,
                    "app_url": trace_login_app_url(),
                }),
            )
        })
        .collect();
    fs::write(
        auth_dir.join("auth.json"),
        serde_json::json!({ "profiles": profiles }).to_string(),
    )
    .expect("write auth store");
}

fn bt_trace_environment_command(config_home: &Path) -> Command {
    let mut cmd = bt_command();
    clear_braintrust_auth_env(&mut cmd);
    cmd.env("XDG_CONFIG_HOME", config_home)
        .env("BRAINTRUST_API_KEY", "test-api-key")
        .env("BRAINTRUST_API_URL", "http://127.0.0.1:1")
        .env("BRAINTRUST_APP_URL", trace_login_app_url())
        .env("BRAINTRUST_ORG_NAME", "test-org");
    cmd
}

/// A local app URL whose `/api/apikey/login` lists every synthetic org the
/// trace tests use. It serves any number of requests for the life of the test
/// process, since setup, hooks, and the daemon each resolve auth leases.
fn trace_login_app_url() -> &'static str {
    use std::io::{Read as _, Write as _};
    static URL: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    URL.get_or_init(|| {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind login server");
        let address = listener.local_addr().expect("login server address");
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                let mut request = [0_u8; 8192];
                let _ = stream.read(&mut request);
                let body = r#"{"org_info":[{"id":"00000000-0000-4000-8000-000000000101","name":"test-org"},{"id":"00000000-0000-4000-8000-000000000102","name":"environment-org"},{"id":"00000000-0000-4000-8000-000000000103","name":"acme"},{"id":"00000000-0000-4000-8000-000000000104","name":"work"}]}"#;
                let _ = write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
            }
        });
        format!("http://{address}")
    })
}

fn write_executable(path: &Path) {
    fs::write(path, "#!/bin/sh\nexit 0\n").expect("write executable");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut perms = fs::metadata(path).expect("metadata").permissions();
        perms.set_mode(0o755);
        fs::set_permissions(path, perms).expect("chmod");
    }
}

// Model the app-server handshake used by the pinned daemon dependency.
#[cfg(unix)]
fn codex_probe_script(path: &Path, managed: bool) -> String {
    use serde_json::json;
    let events = [
        "SessionStart",
        "UserPromptSubmit",
        "PreToolUse",
        "PermissionRequest",
        "PostToolUse",
        "PreCompact",
        "PostCompact",
        "SubagentStart",
        "SubagentStop",
        "Stop",
        "Interrupt",
        "SessionEnd",
    ];
    let quote = |value: &str| format!("'{}'", value.replace('\'', "'\"'\"'"));
    let hook_path = path.with_extension("hooks.json");
    let definitions: serde_json::Map<String, serde_json::Value> = events.iter().map(|event| {
        (event.to_string(), json!([{"hooks":[{"type":"command","command":"bt trace hook --source codex","commandWindows":"bt trace hook --source codex","statusMessage":"Braintrust tracing"}]}]))
    }).collect();
    fs::write(
        &hook_path,
        serde_json::to_vec(&json!({"hooks": definitions})).unwrap(),
    )
    .unwrap();
    let command = if managed {
        [
            env!("CARGO_BIN_EXE_bt"),
            "trace",
            "hook",
            "--source",
            "codex",
            "--managed-run-hook",
        ]
        .map(quote)
        .join(" ")
    } else {
        "bt trace hook --source codex".to_string()
    };
    let hooks: Vec<_> = events.iter().enumerate().map(|(index, event)| {
        let event = format!("{}{}", event[..1].to_ascii_lowercase(), &event[1..]);
        json!({"eventName":event,"source":if managed {"sessionFlags"} else {"plugin"},"pluginId":"trace-codex@braintrust-codex-plugins","sourcePath":hook_path,"handlerType":"command","command":command,"enabled":true,"isManaged":false,"trustStatus":"trusted","key":format!("test-hook-{index}"),"currentHash":format!("test-hash-{index}")})
    }).collect();
    let mut cases = String::new();
    for (method, id, result) in [
        ("initialize", 1, json!({})),
        (
            "config/read",
            2,
            json!({"config":{"features":{"hooks":true}}}),
        ),
        (
            "plugin/list",
            3,
            json!({"marketplaces":[{"plugins":[{"id":"trace-codex@braintrust-codex-plugins","installed":true,"enabled":true}]}]}),
        ),
    ] {
        let response = quote(&json!({"id":id,"result":result}).to_string());
        cases.push_str(&format!(
            "*'\"method\":\"{method}\"'*) printf '%s\\n' {response} ;;\n"
        ));
    }
    for id in if managed { vec![2] } else { vec![4, 6] } {
        let response =
            quote(&json!({"id":id,"result":{"data":[{"errors":[],"hooks":hooks}]}}).to_string());
        cases.push_str(&format!(
            "*'\"id\":{id},'*'\"method\":\"hooks/list\"'*) printf '%s\\n' {response} ;;\n"
        ));
    }
    format!("for argument in \"$@\"; do\nif [ \"$argument\" = app-server ]; then\nwhile IFS= read -r request; do\ncase \"$request\" in\n{cases}esac\ndone\nexit 0\nfi\ndone\n")
}

#[cfg(unix)]
fn write_agent_cli(path: &Path, marketplace_json: &str, plugin_json: &str) {
    let probe = codex_probe_script(path, false);
    let script = format!(
        r#"#!/bin/sh
{probe}printf '%s\n' "$*" >> "$AGENT_SETUP_LOG"
case "$*" in
  "plugin marketplace list --json")
    printf '%s\n' '{marketplace_json}'
    ;;
  "plugin list --json")
    printf '%s\n' '{plugin_json}'
    ;;
esac
"#
    );
    fs::write(path, script).expect("write fake agent CLI");
    use std::os::unix::fs::PermissionsExt;
    let mut perms = fs::metadata(path).expect("metadata").permissions();
    perms.set_mode(0o755);
    fs::set_permissions(path, perms).expect("chmod");
}

#[cfg(unix)]
fn write_run_agent(path: &Path) {
    let probe = codex_probe_script(path, true);
    fs::write(
        path,
        format!("#!/bin/sh\n{probe}{}", "if [ \"$1\" = --version ] && [ -n \"$AGENT_RUN_VERSION\" ]; then printf '%s\\n' \"$AGENT_RUN_VERSION\"; fi\nprintf '%s\\n' \"$*\" > \"$AGENT_RUN_LOG\"\nprintf '%s\\n' \"$BT_TRACE_INVOCATION_SETTINGS\" > \"$AGENT_RUN_SETTINGS\"\nif [ -n \"$AGENT_RUN_DAEMON_ENV\" ]; then printf '%s\\n%s\\n' \"$BT_DAEMON_SOCKET\" \"$BT_DAEMON_DATA_DIR\" > \"$AGENT_RUN_DAEMON_ENV\"; fi\nif [ -n \"$AGENT_RUN_CONFIG\" ]; then printf '%s\\n' \"$OPENCODE_CONFIG_CONTENT\" > \"$AGENT_RUN_CONFIG\"; fi\n"),
    )
    .expect("write fake run agent");
    use std::os::unix::fs::PermissionsExt;
    let mut perms = fs::metadata(path).expect("metadata").permissions();
    perms.set_mode(0o755);
    fs::set_permissions(path, perms).expect("chmod");
}

#[cfg(unix)]
fn serve_login_once() -> (String, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind login server");
    let address = listener.local_addr().expect("login server address");
    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept login request");
        let mut request = [0_u8; 4096];
        let size = stream.read(&mut request).expect("read login request");
        let request = String::from_utf8_lossy(&request[..size]);
        assert!(request.starts_with("POST /api/apikey/login "));

        let body = r#"{"org_info":[{"id":"org-1","name":"test-org","api_url":"https://api.braintrust.dev"}]}"#;
        write!(
            stream,
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        )
        .expect("write login response");
    });
    (format!("http://{address}"), handle)
}

fn make_git_repo() -> tempfile::TempDir {
    let dir = tempfile::tempdir().expect("tempdir");
    fs::write(dir.path().join(".git"), "gitdir: /tmp/fake").expect("write .git");
    dir
}

fn write_auth_store(config_home: &Path, profiles: &[(&str, &str)]) {
    let auth_dir = config_home.join("bt");
    fs::create_dir_all(&auth_dir).expect("create auth dir");

    let mut entries = Vec::new();
    for (profile, org) in profiles {
        entries.push(format!(
            "\"{profile}\":{{\"auth_kind\":\"api_key\",\"org_name\":\"{org}\"}}"
        ));
    }

    let body = format!("{{\"profiles\":{{{}}}}}", entries.join(","));
    fs::write(auth_dir.join("auth.json"), body).expect("write auth store");
}

/// Record a default org the way `bt init` and `bt switch` do.
#[cfg(unix)]
fn write_config_org(config_home: &Path, org: &str) {
    let config_dir = config_home.join("bt");
    fs::create_dir_all(&config_dir).expect("create config dir");
    fs::write(
        config_dir.join("config.json"),
        format!("{{\"org\":\"{org}\"}}"),
    )
    .expect("write config");
}

/// Store a synthetic credential for each profile so commands that resolve a
/// credential (rather than only listing profiles) can run offline.
fn write_profile_secrets(config_home: &Path, profiles: &[&str]) {
    let auth_dir = config_home.join("bt");
    fs::create_dir_all(&auth_dir).expect("create auth dir");

    let entries: Vec<String> = profiles
        .iter()
        .map(|profile| format!("\"{profile}\":\"test-api-key\""))
        .collect();
    let body = format!("{{\"secrets\":{{{}}}}}", entries.join(","));
    fs::write(auth_dir.join("secrets.json"), body).expect("write secret store");
}

#[cfg(unix)]
fn bt_command_with_unavailable_credential_store(bin_dir: &Path) -> Command {
    // Keep fallback tests isolated from the developer's real macOS Keychain.
    #[cfg(target_os = "macos")]
    let mut cmd = {
        let mut cmd = Command::new("/usr/bin/sandbox-exec");
        cmd.args([
            "-p",
            r#"(version 1) (allow default) (deny process-exec (literal "/usr/bin/security"))"#,
        ])
        .arg(assert_cmd::cargo::cargo_bin!("bt"));
        cmd
    };
    #[cfg(not(target_os = "macos"))]
    let mut cmd = bt_command();

    clear_braintrust_auth_env(&mut cmd);
    fs::create_dir_all(bin_dir).expect("create fake credential bin dir");
    let security = bin_dir.join("security");
    write_executable(&security);
    fs::write(
        &security,
        "#!/bin/sh\n: > \"${0%/*}/security-called\"\ncase \"$1\" in\n  find-generic-password|delete-generic-password) exit 44 ;;\n  *) exit 1 ;;\nesac\n",
    )
    .expect("write fake security");

    let secret_tool = bin_dir.join("secret-tool");
    write_executable(&secret_tool);
    fs::write(
        &secret_tool,
        "#!/bin/sh\nif [ \"$1\" = store ]; then cat >/dev/null; fi\nexit 1\n",
    )
    .expect("write fake secret-tool");

    let mut paths = vec![bin_dir.to_path_buf()];
    if let Some(path) = std::env::var_os("PATH") {
        paths.extend(std::env::split_paths(&path));
    }
    cmd.env("PATH", std::env::join_paths(paths).expect("join PATH"));
    cmd
}

#[test]
fn global_quiet_flag_still_parses_for_other_commands() {
    bt_command().args(["status", "--quiet"]).assert().success();
}

#[test]
fn quiet_flag_still_parses_for_setup_subcommands() {
    bt_command()
        .args(["setup", "skills", "--quiet", "--help"])
        .assert()
        .success();
}

#[test]
fn setup_instrument_quiet_no_longer_aliases_background() {
    bt_command()
        .args(["setup", "instrument", "--quiet", "--tui", "--help"])
        .assert()
        .success();
}

#[test]
fn setup_verbose_is_accepted_after_subcommand() {
    bt_command()
        .args(["setup", "skills", "--verbose", "--help"])
        .assert()
        .success();
}

#[test]
fn update_help_exposes_self_update_flags() {
    bt_command()
        .args(["update", "--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains("--check"))
        .stdout(predicate::str::contains("--channel"));
}

#[test]
fn self_update_remains_as_hidden_compatibility_path() {
    bt_command()
        .args(["self", "update", "--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains("--check"))
        .stdout(predicate::str::contains("--channel"));
}

#[test]
fn top_level_help_shows_update_not_self() {
    bt_command()
        .args(["--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains("update"))
        .stdout(predicate::str::contains("Update bt in-place"))
        .stdout(predicate::str::contains("self         Self-management commands").not());
}

#[test]
fn mcp_help_works_without_login() {
    let home = tempfile::tempdir().expect("home tempdir");
    let logged_out = || {
        let mut cmd = bt_command();
        clear_braintrust_auth_env(&mut cmd);
        cmd.env("HOME", home.path())
            .env("XDG_CONFIG_HOME", home.path().join(".config"));
        cmd
    };
    for (args, expected) in [
        (
            vec!["--help"],
            "mcp           Discover and run tools exposed by the Braintrust MCP server",
        ),
        (vec!["mcp", "--help"], "Usage: bt mcp [OPTIONS] <COMMAND>"),
        (vec!["help", "mcp"], "Usage: bt mcp [OPTIONS] <COMMAND>"),
        (
            vec!["--profile", "test-profile", "mcp", "-h"],
            "Usage: bt mcp",
        ),
        (vec!["mcp", "list", "--help"], "Usage: bt mcp list"),
        (
            vec!["mcp", "run", "--help"],
            "Run `bt mcp list` to see available tools",
        ),
        (
            vec!["help", "mcp", "run"],
            "Run `bt mcp list` to see available tools",
        ),
    ] {
        logged_out()
            .args(&args)
            .assert()
            .success()
            .stdout(predicate::str::contains(expected));
    }
    logged_out()
        .args(["mcp", "list"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("no login credentials found"));
}

#[test]
fn top_level_help_shows_profiles() {
    bt_command()
        .args(["--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains("profiles"));
    bt_command()
        .args(["--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "Manage saved Braintrust login profiles",
        ));
}

#[test]
fn profiles_list_json_reads_saved_profiles_without_login() {
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let auth_dir = config_home.path().join("bt");
    fs::create_dir_all(&auth_dir).expect("create auth dir");
    fs::write(
        auth_dir.join("auth.json"),
        r#"{"profiles":{"oauth-profile":{"auth_kind":"oauth","api_url":"https://oauth-api.test.example","app_url":"https://app.test.example","user_name":"Test User","email":"user@test.example"},"test-profile":{"auth_kind":"api_key","app_url":"https://app.test.example","org_name":"test-org","org_bound":true,"api_key_hint":"sk-****test"}}}"#,
    )
    .expect("write auth store");

    let mut cmd = bt_command();
    clear_braintrust_auth_env(&mut cmd);
    cmd.env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .args(["profiles", "list", "--json"])
        .assert()
        .success()
        .stdout(predicate::str::contains("\"name\":\"oauth-profile\""))
        .stdout(predicate::str::contains("\"auth\":\"oauth\""))
        .stdout(predicate::str::contains("\"name\":\"test-profile\""))
        .stdout(predicate::str::contains("\"org\":\"test-org\""));
}

#[test]
fn profiles_list_uses_email_column() {
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let auth_dir = config_home.path().join("bt");
    fs::create_dir_all(&auth_dir).expect("create auth dir");
    fs::write(
        auth_dir.join("auth.json"),
        r#"{"profiles":{"test-profile":{"auth_kind":"oauth","app_url":"https://app.test.example","email":"user@test.example"}}}"#,
    )
    .expect("write auth store");

    let mut cmd = bt_command();
    clear_braintrust_auth_env(&mut cmd);
    cmd.env("NO_COLOR", "1")
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .args(["profiles", "list"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Email"))
        .stdout(predicate::str::contains("user@test.example"))
        .stdout(predicate::str::contains("Identity / org").not());
}

#[test]
fn status_verbose_explicitly_shows_unset_profile() {
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let mut cmd = bt_command();
    clear_braintrust_auth_env(&mut cmd);
    cmd.env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .args(["status", "--verbose"])
        .assert()
        .success()
        .stdout(predicate::str::contains("profile: (unset)"));
}

#[test]
fn status_only_reports_project_id_for_the_saved_organization() {
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let work = tempfile::tempdir().expect("work tempdir");
    fs::create_dir_all(work.path().join(".bt")).expect("create local config dir");
    fs::write(
        work.path().join(".bt/config.json"),
        r#"{"org":"test-org","project":"shared-project","project_id":"test-project-id"}"#,
    )
    .expect("write local config");

    for (org, expected_id) in [("test-org", Some("test-project-id")), ("other-org", None)] {
        let mut cmd = bt_command();
        clear_braintrust_auth_env(&mut cmd);
        let stdout = cmd
            .current_dir(work.path())
            .env("HOME", home.path())
            .env("XDG_CONFIG_HOME", config_home.path())
            .args([
                "status",
                "--org",
                org,
                "--project",
                "shared-project",
                "--json",
            ])
            .assert()
            .success()
            .get_output()
            .stdout
            .clone();
        let output: serde_json::Value = serde_json::from_slice(&stdout).expect("status emits JSON");
        assert_eq!(output["org"], org);
        assert_eq!(output["project"], "shared-project");
        assert_eq!(
            output.get("project_id").and_then(|id| id.as_str()),
            expected_id
        );
    }
}

#[test]
fn status_drops_project_id_when_local_config_changes_organization() {
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let work = tempfile::tempdir().expect("work tempdir");
    fs::create_dir_all(config_home.path().join("bt")).expect("create global config dir");
    fs::write(
        config_home.path().join("bt/config.json"),
        r#"{"org":"test-org","project":"shared-project","project_id":"test-project-id"}"#,
    )
    .expect("write global config");
    fs::create_dir_all(work.path().join(".bt")).expect("create local config dir");
    fs::write(
        work.path().join(".bt/config.json"),
        r#"{"org":"other-org"}"#,
    )
    .expect("write local config");

    let mut cmd = bt_command();
    clear_braintrust_auth_env(&mut cmd);
    let stdout = cmd
        .current_dir(work.path())
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .args(["status", "--json"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let output: serde_json::Value = serde_json::from_slice(&stdout).expect("status emits JSON");
    assert_eq!(output["org"], "other-org");
    assert_eq!(output.get("project_id").and_then(|id| id.as_str()), None);
}

#[test]
fn bare_status_does_not_render_the_all_profiles_report() {
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let mut cmd = bt_command();
    clear_braintrust_auth_env(&mut cmd);
    cmd.env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .args(["status"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Saved login profiles").not())
        .stdout(predicate::str::contains("Credential precedence").not())
        .stdout(predicate::str::contains("Profile metadata").not())
        .stdout(predicate::str::contains("Secret storage").not());
}

#[test]
fn status_all_only_shows_precedence_for_an_active_override() {
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");

    let mut without_override = bt_command();
    clear_braintrust_auth_env(&mut without_override);
    without_override
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .args(["status", "--all"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Saved login profiles"))
        .stdout(predicate::str::contains("Credential precedence").not());

    let mut with_override = bt_command();
    clear_braintrust_auth_env(&mut with_override);
    with_override
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .env("BRAINTRUST_API_KEY", "synthetic-api-key")
        .args(["status", "--all"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Credential precedence"))
        .stdout(predicate::str::contains(
            "BRAINTRUST_API_KEY overrides saved profiles",
        ));
}

#[cfg(unix)]
#[test]
fn profiles_delete_removes_metadata_and_credentials() {
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let fake_bin = tempfile::tempdir().expect("fake bin tempdir");
    write_auth_store(
        config_home.path(),
        &[("test-profile", "test-org"), ("other-profile", "other-org")],
    );
    write_profile_secrets(config_home.path(), &["test-profile", "other-profile"]);
    fs::write(
        config_home.path().join("bt/config.json"),
        r#"{"profile":"test-profile","org":"test-org"}"#,
    )
    .expect("write global config");

    let mut cmd = bt_command_with_unavailable_credential_store(fake_bin.path());
    cmd.env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .args(["profiles", "delete", "test-profile", "--force", "--json"])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            r#"{"name":"test-profile","status":"deleted"}"#,
        ));

    let auth: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(config_home.path().join("bt/auth.json")).expect("read auth store"),
    )
    .expect("parse auth store");
    assert!(auth["profiles"].get("test-profile").is_none());
    assert!(auth["profiles"].get("other-profile").is_some());

    let secrets: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(config_home.path().join("bt/secrets.json")).expect("read secret store"),
    )
    .expect("parse secret store");
    assert!(secrets["secrets"].get("test-profile").is_none());
    assert!(secrets["secrets"].get("other-profile").is_some());

    let config: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(config_home.path().join("bt/config.json")).expect("read config"),
    )
    .expect("parse config");
    assert!(config["profile"].is_null());
    assert_eq!(config["org"], "test-org");
}

#[cfg(unix)]
#[test]
fn profiles_delete_preserves_profile_when_a_config_update_fails() {
    let repo = make_git_repo();
    fs::create_dir_all(repo.path().join(".bt")).expect("create local bt dir");
    fs::write(repo.path().join(".bt/config.json"), "not valid JSON")
        .expect("write invalid local config");
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let fake_bin = tempfile::tempdir().expect("fake bin tempdir");
    write_auth_store(config_home.path(), &[("test-profile", "test-org")]);
    write_profile_secrets(config_home.path(), &["test-profile"]);
    fs::write(
        config_home.path().join("bt/config.json"),
        r#"{"profile":"test-profile","org":"test-org"}"#,
    )
    .expect("write global config");

    let mut cmd = bt_command_with_unavailable_credential_store(fake_bin.path());
    cmd.current_dir(repo.path())
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .args(["profiles", "delete", "test-profile", "--force"])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "failed to clear config references for profile 'test-profile'",
        ));

    let auth: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(config_home.path().join("bt/auth.json")).expect("read auth store"),
    )
    .expect("parse auth store");
    assert!(auth["profiles"].get("test-profile").is_some());

    let secrets: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(config_home.path().join("bt/secrets.json")).expect("read secrets"),
    )
    .expect("parse secret store");
    assert_eq!(secrets["secrets"]["test-profile"], "test-api-key");

    let global_config: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(config_home.path().join("bt/config.json")).expect("read config"),
    )
    .expect("parse global config");
    assert!(global_config["profile"].is_null());
}

#[cfg(unix)]
#[test]
fn logout_all_removes_every_saved_login_without_revoking_credentials() {
    let repo = make_git_repo();
    fs::create_dir_all(repo.path().join(".bt")).expect("create local bt dir");
    fs::write(
        repo.path().join(".bt/config.json"),
        r#"{"profile":"second-profile","org":"second-org"}"#,
    )
    .expect("write local config");
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let fake_bin = tempfile::tempdir().expect("fake bin tempdir");
    write_auth_store(
        config_home.path(),
        &[
            ("first-profile", "first-org"),
            ("second-profile", "second-org"),
        ],
    );
    write_profile_secrets(config_home.path(), &["first-profile", "second-profile"]);
    fs::write(
        config_home.path().join("bt/config.json"),
        r#"{"profile":"first-profile","org":"first-org"}"#,
    )
    .expect("write global config");

    let mut cmd = bt_command_with_unavailable_credential_store(fake_bin.path());
    let output = cmd
        .current_dir(repo.path())
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .env("BRAINTRUST_PROFILE", "first-profile")
        .args(["logout", "--all", "--force", "--json"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let result: serde_json::Value =
        serde_json::from_slice(&output).expect("parse logout JSON output");
    assert_eq!(result["status"], "deleted");
    assert_eq!(result["results"].as_array().unwrap().len(), 2);
    assert!(result["results"]
        .as_array()
        .unwrap()
        .iter()
        .all(|entry| entry["revoked"] == false));

    let auth: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(config_home.path().join("bt/auth.json")).expect("read auth store"),
    )
    .expect("parse auth store");
    assert!(auth["profiles"].as_object().unwrap().is_empty());

    let secrets: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(config_home.path().join("bt/secrets.json")).expect("read secret store"),
    )
    .expect("parse secret store");
    assert!(secrets["secrets"].as_object().unwrap().is_empty());

    let global_config: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(config_home.path().join("bt/config.json")).expect("read global config"),
    )
    .expect("parse global config");
    assert!(global_config["profile"].is_null());
    assert_eq!(global_config["org"], "first-org");

    let local_config: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(repo.path().join(".bt/config.json")).expect("read local config"),
    )
    .expect("parse local config");
    assert!(local_config["profile"].is_null());
    assert_eq!(local_config["org"], "second-org");
}

#[cfg(unix)]
#[test]
fn logout_all_preserves_every_profile_when_a_config_update_fails() {
    let repo = make_git_repo();
    fs::create_dir_all(repo.path().join(".bt")).expect("create local bt dir");
    fs::write(repo.path().join(".bt/config.json"), "not valid JSON")
        .expect("write invalid local config");
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let fake_bin = tempfile::tempdir().expect("fake bin tempdir");
    write_auth_store(
        config_home.path(),
        &[
            ("first-profile", "first-org"),
            ("second-profile", "second-org"),
        ],
    );
    write_profile_secrets(config_home.path(), &["first-profile", "second-profile"]);
    fs::write(
        config_home.path().join("bt/config.json"),
        r#"{"profile":"first-profile","org":"first-org"}"#,
    )
    .expect("write global config");

    let mut cmd = bt_command_with_unavailable_credential_store(fake_bin.path());
    cmd.current_dir(repo.path())
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .args(["logout", "--all", "--force"])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "failed to clear config references for profile",
        ));

    let auth: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(config_home.path().join("bt/auth.json")).expect("read auth store"),
    )
    .expect("parse auth store");
    assert_eq!(auth["profiles"].as_object().unwrap().len(), 2);

    let secrets: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(config_home.path().join("bt/secrets.json")).expect("read secrets"),
    )
    .expect("parse secret store");
    assert_eq!(secrets["secrets"].as_object().unwrap().len(), 2);
}

#[test]
fn logout_all_rejects_an_explicit_profile() {
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    write_auth_store(config_home.path(), &[("test-profile", "test-org")]);

    let mut cmd = bt_command();
    clear_braintrust_auth_env(&mut cmd);
    cmd.env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .args(["logout", "--all", "--force", "--profile", "test-profile"])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "--all cannot be combined with --profile",
        ));
}

#[test]
fn logout_all_requires_force_without_a_terminal() {
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    write_auth_store(config_home.path(), &[("test-profile", "test-org")]);

    let mut cmd = bt_command();
    clear_braintrust_auth_env(&mut cmd);
    cmd.env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .args(["logout", "--all"])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "rerun with --force in non-interactive mode",
        ));
}

#[cfg(unix)]
#[test]
fn profiles_rename_moves_credentials_and_updates_config() {
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let fake_bin = tempfile::tempdir().expect("fake bin tempdir");
    write_auth_store(config_home.path(), &[("old-profile", "test-org")]);
    write_profile_secrets(config_home.path(), &["old-profile"]);
    fs::write(
        config_home.path().join("bt/config.json"),
        r#"{"profile":"old-profile","org":"test-org"}"#,
    )
    .expect("write global config");

    let mut cmd = bt_command_with_unavailable_credential_store(fake_bin.path());
    cmd.env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .args([
            "profiles",
            "rename",
            "old-profile",
            "renamed-profile",
            "--json",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            r#"{"name":"renamed-profile","previous_name":"old-profile","status":"renamed"}"#,
        ));

    let auth: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(config_home.path().join("bt/auth.json")).expect("read auth store"),
    )
    .expect("parse auth store");
    assert!(auth["profiles"].get("old-profile").is_none());
    assert!(auth["profiles"].get("renamed-profile").is_some());
    assert!(auth["profile_ids"].get("old-profile").is_none());
    assert!(uuid::Uuid::parse_str(
        auth["profile_ids"]["renamed-profile"]
            .as_str()
            .expect("stable profile ID"),
    )
    .is_ok());

    let secrets: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(config_home.path().join("bt/secrets.json")).expect("read secret store"),
    )
    .expect("parse secret store");
    assert!(secrets["secrets"].get("old-profile").is_none());
    assert_eq!(secrets["secrets"]["renamed-profile"], "test-api-key");
    #[cfg(target_os = "macos")]
    assert!(
        !fake_bin.path().join("security-called").exists(),
        "Keychain commands must ignore security executables on PATH"
    );

    let config: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(config_home.path().join("bt/config.json")).expect("read config"),
    )
    .expect("parse config");
    assert_eq!(config["profile"], "renamed-profile");
    assert_eq!(config["org"], "test-org");
}

#[cfg(unix)]
#[test]
fn profiles_rename_keeps_both_names_resolvable_when_a_config_update_fails() {
    let repo = make_git_repo();
    fs::create_dir_all(repo.path().join(".bt")).expect("create local bt dir");
    fs::write(repo.path().join(".bt/config.json"), "not valid JSON")
        .expect("write invalid local config");
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let fake_bin = tempfile::tempdir().expect("fake bin tempdir");
    write_auth_store(config_home.path(), &[("old-profile", "test-org")]);
    write_profile_secrets(config_home.path(), &["old-profile"]);
    fs::write(
        config_home.path().join("bt/config.json"),
        r#"{"profile":"old-profile","org":"test-org"}"#,
    )
    .expect("write global config");

    let mut cmd = bt_command_with_unavailable_credential_store(fake_bin.path());
    cmd.current_dir(repo.path())
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .args(["profiles", "rename", "old-profile", "new-profile"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("both profiles remain available"));

    let auth: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(config_home.path().join("bt/auth.json")).expect("read auth store"),
    )
    .expect("parse auth store");
    assert!(auth["profiles"].get("old-profile").is_some());
    assert!(auth["profiles"].get("new-profile").is_some());

    let secrets: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(config_home.path().join("bt/secrets.json")).expect("read secrets"),
    )
    .expect("parse secret store");
    assert_eq!(secrets["secrets"]["old-profile"], "test-api-key");
    assert_eq!(secrets["secrets"]["new-profile"], "test-api-key");

    let global_config: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(config_home.path().join("bt/config.json")).expect("read config"),
    )
    .expect("parse global config");
    assert_eq!(global_config["profile"], "new-profile");
}

#[cfg(unix)]
#[test]
fn profiles_rename_moves_oauth_credentials() {
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let fake_bin = tempfile::tempdir().expect("fake bin tempdir");
    let auth_dir = config_home.path().join("bt");
    fs::create_dir_all(&auth_dir).expect("create auth dir");
    fs::write(
        auth_dir.join("auth.json"),
        r#"{"profiles":{"old-oauth":{"auth_kind":"oauth","api_url":"https://oauth-api.test.example","app_url":"https://app.test.example","oauth_client_id":"bt_cli_test"}}}"#,
    )
    .expect("write auth store");
    fs::write(
        auth_dir.join("secrets.json"),
        r#"{"secrets":{"oauth_refresh::old-oauth":"test-refresh-token","oauth_access::old-oauth":"test-access-token"}}"#,
    )
    .expect("write secret store");

    let mut cmd = bt_command_with_unavailable_credential_store(fake_bin.path());
    cmd.env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .args(["profiles", "rename", "old-oauth", "renamed-oauth", "--json"])
        .assert()
        .success();

    let secrets: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(auth_dir.join("secrets.json")).expect("read secret store"),
    )
    .expect("parse secret store");
    assert!(secrets["secrets"].get("oauth_refresh::old-oauth").is_none());
    assert!(secrets["secrets"].get("oauth_access::old-oauth").is_none());
    assert_eq!(
        secrets["secrets"]["oauth_refresh::renamed-oauth"],
        "test-refresh-token"
    );
    assert_eq!(
        secrets["secrets"]["oauth_access::renamed-oauth"],
        "test-access-token"
    );
}

#[test]
fn profiles_doctor_reports_only_orphaned_plaintext_credentials() {
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let auth_dir = config_home.path().join("bt");
    fs::create_dir_all(&auth_dir).expect("create auth dir");
    fs::write(
        auth_dir.join("auth.json"),
        r#"{"profiles":{"kept":{"auth_kind":"api_key"}}}"#,
    )
    .expect("write auth store");
    fs::write(
        auth_dir.join("secrets.json"),
        r#"{"secrets":{"kept":"kept-secret","orphan":"orphan-secret","oauth_refresh::missing":"refresh-secret"}}"#,
    )
    .expect("write secret store");

    let mut cmd = bt_command();
    clear_braintrust_auth_env(&mut cmd);
    cmd.env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .args(["profiles", "doctor", "--json"])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "\"status\":\"orphaned_credentials\"",
        ))
        .stdout(predicate::str::contains("\"orphan\""))
        .stdout(predicate::str::contains("oauth_refresh::missing"))
        .stdout(predicate::str::contains("kept-secret").not())
        .stdout(predicate::str::contains("orphan-secret").not());
}

#[test]
fn profiles_repair_removes_only_currently_orphaned_plaintext_credentials() {
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let auth_dir = config_home.path().join("bt");
    fs::create_dir_all(&auth_dir).expect("create auth dir");
    fs::write(
        auth_dir.join("auth.json"),
        r#"{"profiles":{"kept":{"auth_kind":"api_key"}}}"#,
    )
    .expect("write auth store");
    fs::write(
        auth_dir.join("secrets.json"),
        r#"{"secrets":{"kept":"kept-secret","orphan":"orphan-secret","oauth_access::missing":"access-secret"}}"#,
    )
    .expect("write secret store");

    let mut cmd = bt_command();
    clear_braintrust_auth_env(&mut cmd);
    cmd.env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .args(["profiles", "repair", "--force", "--json"])
        .assert()
        .success()
        .stdout(predicate::str::contains("\"status\":\"repaired\""));

    let secrets: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(auth_dir.join("secrets.json")).expect("read secret store"),
    )
    .expect("parse secret store");
    assert_eq!(secrets["secrets"]["kept"], "kept-secret");
    assert!(secrets["secrets"].get("orphan").is_none());
    assert!(secrets["secrets"].get("oauth_access::missing").is_none());
}

#[cfg(unix)]
#[test]
fn profiles_repair_accepts_an_explicit_deleted_profile_for_keychain_cleanup() {
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let fake_bin = tempfile::tempdir().expect("fake bin tempdir");
    let auth_dir = config_home.path().join("bt");
    fs::create_dir_all(&auth_dir).expect("create auth dir");
    fs::write(auth_dir.join("auth.json"), r#"{"profiles":{}}"#).expect("write auth store");
    fs::write(
        auth_dir.join("secrets.json"),
        r#"{"secrets":{"deleted":"api-secret","oauth_refresh::deleted":"refresh-secret","oauth_access::deleted":"access-secret"}}"#,
    )
    .expect("write secret store");

    let mut cmd = bt_command_with_unavailable_credential_store(fake_bin.path());
    cmd.env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .args(["profiles", "repair", "deleted", "--force", "--json"])
        .assert()
        .success()
        .stdout(predicate::str::contains("\"scope\":\"named_credentials\""))
        .stdout(predicate::str::contains("\"deleted\""));

    let secrets: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(auth_dir.join("secrets.json")).expect("read secret store"),
    )
    .expect("parse secret store");
    assert_eq!(secrets["secrets"], serde_json::json!({}));
}

#[test]
fn status_all_json_includes_profile_urls() {
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let auth_dir = config_home.path().join("bt");
    fs::create_dir_all(&auth_dir).expect("create auth dir");
    fs::write(
        auth_dir.join("auth.json"),
        r#"{"profiles":{"test-profile":{"auth_kind":"oauth","api_url":"https://oauth-api.test.example","app_url":"https://app.test.example","oauth_client_id":"bt_cli_test"}}}"#,
    )
    .expect("write auth store");

    let mut cmd = bt_command();
    clear_braintrust_auth_env(&mut cmd);
    cmd.env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .args(["status", "--all", "--json"])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "\"app_url\":\"https://app.test.example\"",
        ))
        .stdout(predicate::str::contains(
            "\"api_url\":\"https://oauth-api.test.example\"",
        ));
}

#[test]
fn trace_help_exposes_user_commands_and_hides_internal_commands() {
    bt_command().args(["daemon", "--help"]).assert().failure();
    bt_command().args(["agents", "--help"]).assert().failure();
    bt_command()
        .args(["trace", "--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains("\n  enable"))
        .stdout(predicate::str::contains("\n  doctor"))
        .stdout(predicate::str::contains("\n  import"))
        .stdout(predicate::str::contains("\n  run"))
        .stdout(predicate::str::contains("\n  daemon").not())
        .stdout(predicate::str::contains("serve").not())
        .stdout(predicate::str::contains("\n  hook").not())
        .stdout(predicate::str::contains("\n  status").not())
        .stdout(predicate::str::contains("\n  stop").not())
        .stdout(predicate::str::contains("\n  replay").not());

    bt_command()
        .args(["trace", "daemon", "--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Run the tracing daemon"))
        .stdout(predicate::str::contains("--socket"))
        .stdout(predicate::str::contains("--idle-timeout-secs"));

    bt_command()
        .args(["trace", "hook", "--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains("--source"))
        .stdout(predicate::str::contains("--flush-on-turn-end"))
        .stdout(predicate::str::contains("--profile"))
        .stdout(predicate::str::contains("--project"));

    bt_command()
        .args(["trace", "status", "--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains("--socket"));

    bt_command()
        .args(["trace", "stop", "--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains("--socket"));

    bt_command()
        .args(["trace", "import", "--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains("<SOURCE>"))
        .stdout(predicate::str::contains("[SESSION_ID_OR_PATH]..."))
        .stdout(predicate::str::contains("--all"))
        .stdout(predicate::str::contains("codex"))
        .stdout(predicate::str::contains("claude"));

    bt_command()
        .args(["trace", "replay", "--help"])
        .assert()
        .failure();

    bt_command()
        .args(["trace", "setup", "--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains("codex"))
        .stdout(predicate::str::contains("claude"))
        .stdout(predicate::str::contains("opencode"))
        .stdout(predicate::str::contains("pi"));

    bt_command()
        .args(["trace", "run", "--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains("<SOURCE>"))
        .stdout(predicate::str::contains("codex"))
        .stdout(predicate::str::contains("claude"))
        .stdout(predicate::str::contains("opencode"))
        .stdout(predicate::str::contains("pi"));
}

#[test]
fn trace_commands_require_a_project_non_interactively() {
    for args in [
        vec!["trace", "setup", "codex", "--no-input"],
        vec!["trace", "run", "codex", "--no-input"],
        vec![
            "trace",
            "import",
            "codex",
            "00000000-0000-0000-0000-000000000000",
            "--no-input",
        ],
    ] {
        let home = tempfile::tempdir().expect("home tempdir");
        let config_home = tempfile::tempdir().expect("config tempdir");
        write_auth_store(config_home.path(), &[("test-profile", "test-org")]);
        write_profile_secrets(config_home.path(), &["test-profile"]);
        let mut cmd = bt_command();
        clear_braintrust_auth_env(&mut cmd);
        cmd.env("HOME", home.path())
            .env("XDG_CONFIG_HOME", config_home.path())
            .env("BRAINTRUST_PROFILE", "test-profile")
            .env("BRAINTRUST_ORG_NAME", "test-org")
            .args(args)
            .assert()
            .failure()
            .stderr(predicate::str::contains(
                "project choice required in non-interactive mode",
            ))
            .stderr(predicate::str::contains("--project <NAME>"));
    }
}

/// A default org comes from `--org`/`BRAINTRUST_ORG_NAME`, the config file
/// `bt init` and `bt switch` write, or an org-bound API key profile. A bare
/// API key in the environment has none of those, so tracing has to ask.
/// Non-interactively it says so instead of failing inside the trace runtime.
#[test]
fn trace_commands_require_an_org_when_the_credential_resolves_none() {
    for args in [
        vec![
            "trace",
            "setup",
            "codex",
            "--project",
            "test-project",
            "--no-input",
        ],
        vec![
            "trace",
            "run",
            "codex",
            "--project",
            "test-project",
            "--no-input",
        ],
    ] {
        let home = tempfile::tempdir().expect("home tempdir");
        let config_home = tempfile::tempdir().expect("config tempdir");
        let mut cmd = bt_command();
        clear_braintrust_auth_env(&mut cmd);
        if args[1] == "setup" {
            let auth_dir = config_home.path().join("bt");
            fs::create_dir_all(&auth_dir).expect("create auth dir");
            fs::write(
                auth_dir.join("auth.json"),
                r#"{"profiles":{"test-profile":{"auth_kind":"api_key"}}}"#,
            )
            .expect("write unbound profile");
            write_profile_secrets(config_home.path(), &["test-profile"]);
            cmd.env("BRAINTRUST_PROFILE", "test-profile");
        } else {
            cmd.env("BRAINTRUST_API_KEY", "test-api-key");
        }
        cmd.env("HOME", home.path())
            .env("XDG_CONFIG_HOME", config_home.path())
            .args(args)
            .assert()
            .failure()
            .stderr(predicate::str::contains(
                "organization choice required in non-interactive mode",
            ))
            .stderr(predicate::str::contains("--org <NAME>"));
    }
}

/// The other half: the org `bt init` and `bt switch` record in the config file
/// is adopted without asking. `--no-input` makes any attempt to prompt a
/// failure rather than a hang.
#[cfg(unix)]
#[test]
fn trace_setup_adopts_the_configured_org_without_prompting() {
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let bin_dir = tempfile::tempdir().expect("bin tempdir");
    let state_dir = tempfile::tempdir().expect("state tempdir");
    let config = state_dir.path().join("config.json");
    write_agent_cli(
        &bin_dir.path().join("codex"),
        r#"{"marketplaces":[]}"#,
        r#"{"installed":[]}"#,
    );
    write_config_org(config_home.path(), "test-org");
    write_trace_auth_store(config_home.path(), &[("test-profile", "test-org")]);
    write_profile_secrets(config_home.path(), &["test-profile"]);

    let mut cmd = bt_command();
    clear_braintrust_auth_env(&mut cmd);
    cmd.env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .env("PATH", bin_dir.path())
        .env("BRAINTRUST_PROFILE", "test-profile")
        .env("BRAINTRUST_API_URL", "http://127.0.0.1:1")
        .env("AGENT_SETUP_LOG", state_dir.path().join("codex.log"))
        .env("BT_DAEMON_CONFIG", &config)
        .args([
            "trace",
            "setup",
            "codex",
            "--project",
            "test-project",
            "--no-input",
        ])
        .assert()
        .success();

    let settings: serde_json::Value =
        serde_json::from_slice(&fs::read(config).expect("read config")).expect("parse config");
    assert_eq!(settings["route"]["auth"]["org_name"], "test-org");
}

#[cfg(unix)]
#[test]
fn trace_run_uses_the_invocation_project_without_changing_setup() {
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let bin_dir = tempfile::tempdir().expect("bin tempdir");
    let state_dir = tempfile::tempdir().expect("state tempdir");
    let run_log = state_dir.path().join("run.log");
    let run_settings = state_dir.path().join("run-settings.json");
    let run_daemon_env = state_dir.path().join("run-daemon-env.txt");
    let setup_settings = state_dir.path().join("setup-settings.json");
    write_run_agent(&bin_dir.path().join("codex"));

    bt_trace_environment_command(config_home.path())
        .env("HOME", home.path())
        .env("PATH", bin_dir.path())
        .env("AGENT_RUN_LOG", &run_log)
        .env("AGENT_RUN_SETTINGS", &run_settings)
        .env("AGENT_RUN_DAEMON_ENV", &run_daemon_env)
        .env("BT_DAEMON_CONFIG", &setup_settings)
        .args([
            "trace",
            "run",
            "codex",
            "--project",
            "invocation-project",
            "--",
            "--version",
        ])
        .assert()
        .success();

    let args = fs::read_to_string(run_log).expect("read run args");
    assert!(args.contains("--version"));
    let settings: serde_json::Value =
        serde_json::from_slice(&fs::read(run_settings).expect("read invocation settings"))
            .expect("parse invocation settings");
    assert_eq!(
        settings["route"]["destination"]["project_name"],
        "invocation-project"
    );
    assert_eq!(settings["route"]["auth"]["source"], "environment");
    assert!(settings["route"]["auth"].get("profile").is_none());
    let daemon_env = fs::read_to_string(run_daemon_env).expect("read managed daemon environment");
    let mut daemon_env = daemon_env.lines();
    let socket = daemon_env.next().expect("managed daemon socket");
    let data_dir = daemon_env.next().expect("managed daemon data directory");
    assert!(socket.contains("bt-trace-run-"));
    assert!(data_dir.contains("bt-trace-run-"));
    assert!(
        !setup_settings.exists(),
        "managed run must not change persistent setup settings"
    );
}

#[cfg(unix)]
#[test]
fn trace_run_inherits_user_and_project_settings_without_mutating_them() {
    let home = tempfile::tempdir().unwrap();
    let config = tempfile::tempdir().unwrap();
    let bin = tempfile::tempdir().unwrap();
    let repo = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    fs::create_dir(repo.path().join(".git")).unwrap();
    let user = state.path().join("user.json");
    let project = repo.path().join(".braintrust.json");
    let run = state.path().join("run.json");
    let user_text = r#"{"trace_to_braintrust":false,"route":{"auth":{},"destination":{"type":"project_logs","project_name":"user"},"tags":["user"],"additional_metadata":{"nested":{"a":1,"b":2},"list":[1,2]}}}"#;
    let project_text = r#"{"trace_to_braintrust":false,"project":"project","additional_metadata":{"nested":{"b":3},"list":[4]}}"#;
    fs::write(&user, user_text).unwrap();
    fs::write(&project, project_text).unwrap();
    write_run_agent(&bin.path().join("pi"));
    bt_trace_environment_command(config.path())
        .current_dir(repo.path())
        .env("HOME", home.path())
        .env("PATH", bin.path())
        .env("PI_BIN", bin.path().join("pi"))
        .env("AGENT_RUN_LOG", state.path().join("run.log"))
        .env("AGENT_RUN_SETTINGS", &run)
        .env("AGENT_RUN_DAEMON_ENV", state.path().join("daemon.txt"))
        .env("BRAINTRUST_DAEMON_CONFIG", &user)
        .args([
            "trace",
            "run",
            "pi",
            "--inherit",
            "--additional-metadata",
            r#"{"nested":{"c":5},"list":[5]}"#,
            "--",
            "--version",
        ])
        .assert()
        .success();
    let result: serde_json::Value = serde_json::from_slice(&fs::read(&run).unwrap()).unwrap();
    assert_eq!(result["trace_to_braintrust"], true);
    assert_eq!(result["route"]["auth"]["source"], "environment");
    assert_eq!(result["route"]["destination"]["project_name"], "project");
    assert_eq!(result["route"]["tags"], serde_json::json!(["user"]));
    assert_eq!(
        result["route"]["additional_metadata"],
        serde_json::json!({"nested":{"a":1,"b":3,"c":5},"list":[1,2,4,5]})
    );
    bt_trace_environment_command(config.path())
        .current_dir(repo.path())
        .env("HOME", home.path())
        .env("PATH", bin.path())
        .env("PI_BIN", bin.path().join("pi"))
        .env("AGENT_RUN_LOG", state.path().join("run.log"))
        .env("AGENT_RUN_SETTINGS", &run)
        .env("AGENT_RUN_DAEMON_ENV", state.path().join("daemon.txt"))
        .env("BRAINTRUST_DAEMON_CONFIG", &user)
        .args([
            "trace",
            "run",
            "pi",
            "--inherit",
            "--project",
            "explicit",
            "--tag",
            "run",
            "--",
            "--version",
        ])
        .assert()
        .success();
    let overridden: serde_json::Value = serde_json::from_slice(&fs::read(&run).unwrap()).unwrap();
    assert_eq!(
        overridden["route"]["destination"]["project_name"],
        "explicit"
    );
    assert_eq!(
        overridden["route"]["tags"],
        serde_json::json!(["run", "user"])
    );
    assert_eq!(fs::read_to_string(user).unwrap(), user_text);
    assert_eq!(fs::read_to_string(project).unwrap(), project_text);
}

#[cfg(unix)]
#[test]
fn trace_run_inherits_project_plugins_or_replaces_them() {
    let home = tempfile::tempdir().unwrap();
    let config = tempfile::tempdir().unwrap();
    let bin = tempfile::tempdir().unwrap();
    let repo = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    fs::create_dir(repo.path().join(".git")).unwrap();
    fs::create_dir(repo.path().join("plugins")).unwrap();
    let user_plugin = state.path().join("user.mjs");
    let project_plugin = repo.path().join("plugins/project.mjs");
    let invocation_plugin = state.path().join("run.mjs");
    for plugin in [&user_plugin, &project_plugin, &invocation_plugin] {
        fs::write(plugin, "export default span => span").unwrap();
    }
    let user = state.path().join("user.json");
    let project = repo.path().join(".braintrust.json");
    fs::write(&user, serde_json::json!({"trace_to_braintrust":false,"route":{"auth":{"source":"environment"},"destination":{"type":"project_logs","project_name":"user"},"span_plugins":[user_plugin.canonicalize().unwrap()]}}).to_string()).unwrap();
    fs::write(
        &project,
        r#"{"trace_to_braintrust":true,"route":{"span_plugins":["plugins/project.mjs"]}}"#,
    )
    .unwrap();
    write_run_agent(&bin.path().join("pi"));
    let run = state.path().join("run.json");
    let execute = |replace: bool| {
        let mut command = bt_trace_environment_command(config.path());
        command
            .current_dir(repo.path())
            .env("HOME", home.path())
            .env("PATH", bin.path())
            .env("PI_BIN", bin.path().join("pi"))
            .env("AGENT_RUN_LOG", state.path().join("run.log"))
            .env("AGENT_RUN_SETTINGS", &run)
            .env("AGENT_RUN_DAEMON_ENV", state.path().join("daemon.txt"))
            .env("BRAINTRUST_DAEMON_CONFIG", &user)
            .args(["trace", "run", "pi", "--inherit"]);
        if replace {
            command.arg("--no-inherit-plugins");
        }
        command
            .arg("--plugin")
            .arg(&invocation_plugin)
            .args(["--", "--version"])
            .assert()
            .success();
        let result: serde_json::Value = serde_json::from_slice(&fs::read(&run).unwrap()).unwrap();
        result["route"]["span_plugins"].clone()
    };
    assert_eq!(
        execute(false),
        serde_json::json!([
            user_plugin.canonicalize().unwrap(),
            project_plugin.canonicalize().unwrap(),
            invocation_plugin.canonicalize().unwrap()
        ])
    );
    assert_eq!(
        execute(true),
        serde_json::json!([invocation_plugin.canonicalize().unwrap()])
    );
}

#[cfg(unix)]
#[test]
fn trace_enable_persists_environment_auth_and_completes_setup() {
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let bin_dir = tempfile::tempdir().expect("bin tempdir");
    let state_dir = tempfile::tempdir().expect("state tempdir");
    let daemon_config = state_dir.path().join("daemon.json");
    let app_url = trace_login_app_url();
    write_agent_cli(
        &bin_dir.path().join("codex"),
        r#"{"marketplaces":[]}"#,
        r#"{"installed":[]}"#,
    );

    bt_command_with_unavailable_credential_store(bin_dir.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .env("BRAINTRUST_API_KEY", "test-api-key")
        .env("BRAINTRUST_API_URL", "http://127.0.0.1:1")
        .env("BRAINTRUST_ORG_NAME", "test-org")
        .env("HOME", home.path())
        .env("PATH", bin_dir.path())
        .env("AGENT_SETUP_LOG", state_dir.path().join("codex.log"))
        .env("BT_DAEMON_CONFIG", &daemon_config)
        .args([
            "trace",
            "--app-url",
            app_url,
            "enable",
            "codex",
            "--project",
            "agent-traces",
        ])
        .assert()
        .success();

    let auth_store =
        fs::read_to_string(config_home.path().join("bt/auth.json")).expect("saved auth profile");
    assert!(auth_store.contains(r#""profile""#));
    let auth_store: serde_json::Value =
        serde_json::from_str(&auth_store).expect("parse saved auth profile");
    let profile_id = auth_store["profile_ids"]["profile"]
        .as_str()
        .expect("saved profile ID");
    let secrets = fs::read_to_string(config_home.path().join("bt/secrets.json"))
        .expect("saved profile credential");
    assert!(secrets.contains("test-api-key"));
    let settings: serde_json::Value =
        serde_json::from_slice(&fs::read(daemon_config).expect("persistent tracing configuration"))
            .expect("parse tracing configuration");
    assert_eq!(settings["route"]["auth"]["source"], "saved_profile");
    assert_eq!(settings["route"]["auth"]["profile_id"], profile_id);
    assert_eq!(settings["route"]["auth"]["profile"], "profile");
}

#[cfg(unix)]
fn assert_trace_run_opencode_injects_plugin(
    version: &str,
    expected_plugin: &str,
    expected_args: &str,
) {
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let bin_dir = tempfile::tempdir().expect("bin tempdir");
    let state_dir = tempfile::tempdir().expect("state tempdir");
    let run_log = state_dir.path().join("run.log");
    let run_settings = state_dir.path().join("run-settings.json");
    let run_config = state_dir.path().join("run-config.json");
    let global_config = home.path().join(".config/opencode/braintrust.json");
    fs::create_dir_all(global_config.parent().expect("config parent"))
        .expect("create config parent");
    fs::write(&global_config, r#"{"trace_to_braintrust":true}"#).expect("seed global config");
    write_run_agent(&bin_dir.path().join("opencode"));

    bt_trace_command(config_home.path(), "test-profile", "test-org")
        .env("HOME", home.path())
        .env("OPENCODE_BIN", bin_dir.path().join("opencode"))
        .env("AGENT_RUN_LOG", &run_log)
        .env("AGENT_RUN_SETTINGS", &run_settings)
        .env("AGENT_RUN_CONFIG", &run_config)
        .env("AGENT_RUN_VERSION", version)
        .args([
            "trace",
            "run",
            "opencode",
            "--project",
            "isolated-opencode",
            "--",
            "--version",
        ])
        .assert()
        .success();

    let inline: serde_json::Value =
        serde_json::from_slice(&fs::read(run_config).expect("read OpenCode inline config"))
            .expect("parse OpenCode inline config");
    assert_eq!(inline["plugin"], serde_json::json!([expected_plugin]));
    assert_eq!(
        fs::read_to_string(run_log).expect("read OpenCode invocation"),
        expected_args
    );
    let settings: serde_json::Value =
        serde_json::from_slice(&fs::read(run_settings).expect("read invocation settings"))
            .expect("parse invocation settings");
    assert_eq!(
        settings["route"]["destination"]["project_name"],
        "isolated-opencode"
    );
    assert_eq!(
        fs::read_to_string(global_config).expect("read global config"),
        r#"{"trace_to_braintrust":true}"#
    );
}

#[cfg(unix)]
#[test]
fn trace_run_opencode_v1_injects_the_tracing_plugin_without_changing_global_config() {
    assert_trace_run_opencode_injects_plugin(
        "opencode 1.18.4",
        "@braintrust/trace-opencode/tracing",
        "--version\n",
    );
}

#[cfg(unix)]
#[test]
fn trace_run_opencode_v2_injects_the_server_plugin_in_standalone_mode() {
    assert_trace_run_opencode_injects_plugin(
        "2.0.0",
        "@braintrust/trace-opencode",
        "--standalone --version\n",
    );
}

#[cfg(unix)]
#[test]
fn trace_run_pi_injects_the_npm_extension_for_only_that_process() {
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let bin_dir = tempfile::tempdir().expect("bin tempdir");
    let state_dir = tempfile::tempdir().expect("state tempdir");
    let run_log = state_dir.path().join("run.log");
    let run_settings = state_dir.path().join("run-settings.json");
    let global_config = home.path().join(".pi/agent/braintrust.json");
    fs::create_dir_all(global_config.parent().expect("config parent"))
        .expect("create config parent");
    fs::write(&global_config, r#"{"trace_to_braintrust":true}"#).expect("seed global config");
    write_run_agent(&bin_dir.path().join("pi"));

    bt_trace_command(config_home.path(), "test-profile", "test-org")
        .env("HOME", home.path())
        .env("PI_BIN", bin_dir.path().join("pi"))
        .env("AGENT_RUN_LOG", &run_log)
        .env("AGENT_RUN_SETTINGS", &run_settings)
        .args([
            "trace",
            "run",
            "pi",
            "--project",
            "isolated-pi",
            "--",
            "--version",
        ])
        .assert()
        .success();

    assert!(fs::read_to_string(run_log)
        .expect("read Pi arguments")
        .contains("-e npm:@braintrust/pi-extension --version"));
    let settings: serde_json::Value =
        serde_json::from_slice(&fs::read(run_settings).expect("read invocation settings"))
            .expect("parse invocation settings");
    assert_eq!(
        settings["route"]["destination"]["project_name"],
        "isolated-pi"
    );
    assert_eq!(
        fs::read_to_string(global_config).expect("read global config"),
        r#"{"trace_to_braintrust":true}"#
    );
}

#[cfg(unix)]
#[test]
fn trace_stop_gracefully_stops_an_isolated_daemon() {
    use std::process::Stdio;
    use std::thread;
    use std::time::Duration;

    let state = tempfile::tempdir().expect("state tempdir");
    let socket = state.path().join("daemon.sock");
    let bin = env!("CARGO_BIN_EXE_bt");
    let mut daemon = std::process::Command::new(bin)
        .args([
            "trace",
            "daemon",
            "--socket",
            socket.to_str().expect("UTF-8 socket path"),
            "--data-dir",
            state.path().to_str().expect("UTF-8 state path"),
            "--idle-timeout-secs",
            "0",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn tracing daemon");

    for _ in 0..100 {
        if socket.exists() {
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    if !socket.exists() {
        let _ = daemon.kill();
        panic!("tracing daemon did not create its socket");
    }

    bt_command()
        .args([
            "trace",
            "stop",
            "--socket",
            socket.to_str().expect("UTF-8 socket path"),
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Tracing daemon stopped."));

    for _ in 0..100 {
        if let Some(status) = daemon.try_wait().expect("poll tracing daemon") {
            assert!(status.success(), "tracing daemon exited unsuccessfully");

            bt_command()
                .args([
                    "trace",
                    "stop",
                    "--socket",
                    socket.to_str().expect("UTF-8 socket path"),
                ])
                .assert()
                .success()
                .stdout(predicate::str::contains("No tracing daemon is running."));
            return;
        }
        thread::sleep(Duration::from_millis(25));
    }

    let _ = daemon.kill();
    panic!("tracing daemon did not stop");
}

#[test]
fn trace_status_and_stop_honor_global_json_when_daemon_is_absent() {
    #[cfg(unix)]
    let socket = {
        let state = tempfile::tempdir().expect("state tempdir");
        state.path().join("missing.sock")
    };
    #[cfg(windows)]
    let socket = std::path::PathBuf::from(format!(
        r"\\.\pipe\missing-bt-trace-{}",
        uuid::Uuid::new_v4()
    ));

    for (command, expected) in [
        (
            "status",
            serde_json::json!({"command":"status","running":false,"sessions":[]}),
        ),
        (
            "stop",
            serde_json::json!({"command":"stop","running":false,"stopped":false}),
        ),
    ] {
        let stdout = bt_command()
            .args([
                "trace",
                command,
                "--json",
                "--socket",
                socket.to_str().expect("UTF-8 socket path"),
            ])
            .assert()
            .success()
            .get_output()
            .stdout
            .clone();
        let output: serde_json::Value =
            serde_json::from_slice(&stdout).expect("trace command emits JSON");
        assert_eq!(output, expected);
    }
}

#[cfg(unix)]
#[test]
fn trace_setup_codex_installs_plugin_and_preserves_existing_settings() {
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let bin_dir = tempfile::tempdir().expect("bin tempdir");
    let state_dir = tempfile::tempdir().expect("state tempdir");
    write_auth_store(config_home.path(), &[("test-profile", "test-org")]);
    write_profile_secrets(config_home.path(), &["test-profile"]);
    let log = state_dir.path().join("codex.log");
    let config = state_dir.path().join("config.json");
    write_agent_cli(
        &bin_dir.path().join("codex"),
        r#"{"marketplaces":[]}"#,
        r#"{"installed":[]}"#,
    );
    fs::write(
        &config,
        r#"{
          "flushOnTurnEnd": true,
          "additionalMetadata": {"team": "sdk"},
          "apiKey": "legacy-secret",
          "apiUrl": "https://legacy.example",
          "auth": {"type": "legacy"}
        }"#,
    )
    .expect("seed config");

    bt_trace_command(config_home.path(), "test-profile", "test-org")
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .env("PATH", bin_dir.path())
        .env("AGENT_SETUP_LOG", &log)
        .env("BT_DAEMON_CONFIG", &config)
        .args([
            "trace",
            "setup",
            "codex",
            "--profile",
            "test-profile",
            "--org",
            "test-org",
            "--project",
            "agent-traces",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "The Braintrust tracing plugin is installed for Codex",
        ));

    let calls = fs::read_to_string(log).expect("read fake CLI calls");
    assert!(calls.contains("plugin marketplace add braintrustdata/braintrust-codex-plugin"));
    assert!(calls.contains("plugin add trace-codex@braintrust-codex-plugins"));

    let settings: serde_json::Value =
        serde_json::from_slice(&fs::read(config).expect("read config")).expect("parse config");
    assert_eq!(settings["trace_to_braintrust"], true);
    assert!(settings.get("traceToBraintrust").is_none());
    assert_eq!(
        settings["route"]["destination"]["project_name"],
        "agent-traces"
    );
    assert_eq!(settings["route"]["auth"]["profile"], "test-profile");
    assert_eq!(settings["route"]["auth"]["org_name"], "test-org");
    assert_eq!(settings["flushOnTurnEnd"], true);
    assert_eq!(settings["additionalMetadata"]["team"], "sdk");
    assert_eq!(settings["apiKey"], "legacy-secret");
    assert_eq!(settings["apiUrl"], "https://legacy.example");
    assert_eq!(settings["auth"]["type"], "legacy");
}

#[cfg(unix)]
#[test]
fn trace_setup_claude_installs_plugin_and_writes_selected_project() {
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let bin_dir = tempfile::tempdir().expect("bin tempdir");
    let state_dir = tempfile::tempdir().expect("state tempdir");
    let log = state_dir.path().join("claude.log");
    let config = state_dir.path().join("config.json");
    write_agent_cli(&bin_dir.path().join("claude"), "[]", "[]");

    bt_trace_command(config_home.path(), "test-profile", "test-org")
        .env("HOME", home.path())
        .env("PATH", bin_dir.path())
        .env("AGENT_SETUP_LOG", &log)
        .env("BT_DAEMON_CONFIG", &config)
        .args(["trace", "setup", "claude", "--project", "coding-agents"])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "The Braintrust tracing plugin is installed for Claude Code",
        ));

    let calls = fs::read_to_string(log).expect("read fake CLI calls");
    assert!(calls.contains("plugin marketplace add braintrustdata/braintrust-claude-plugin"));
    assert!(calls.contains("plugin install trace-claude-code@braintrust-claude-plugin"));

    let settings: serde_json::Value =
        serde_json::from_slice(&fs::read(config).expect("read config")).expect("parse config");
    assert_eq!(settings["trace_to_braintrust"], true);
    assert_eq!(
        settings["route"]["destination"]["project_name"],
        "coding-agents"
    );
}

#[test]
fn trace_setup_opencode_configures_the_npm_plugin_and_selected_route() {
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let opencode_dir = config_home.path().join("opencode");
    fs::create_dir_all(&opencode_dir).expect("create OpenCode config dir");
    fs::write(
        opencode_dir.join("opencode.json"),
        r#"{"plugin":["other-plugin","@braintrust/trace-opencode@0.9.0"],"model":"test/model"}"#,
    )
    .expect("seed OpenCode config");
    write_auth_store(config_home.path(), &[("work", "acme")]);
    write_profile_secrets(config_home.path(), &["work"]);

    bt_trace_command(config_home.path(), "work", "acme")
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .args([
            "trace",
            "setup",
            "open-code",
            "--profile",
            "work",
            "--org",
            "acme",
            "--project",
            "agent-traces",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("installed for OpenCode"));

    let opencode: serde_json::Value = serde_json::from_slice(
        &fs::read(opencode_dir.join("opencode.json")).expect("read OpenCode config"),
    )
    .expect("parse OpenCode config");
    assert_eq!(opencode["model"], "test/model");
    assert_eq!(
        opencode["plugin"],
        serde_json::json!(["other-plugin", "@braintrust/trace-opencode@^2"])
    );

    let settings: serde_json::Value = serde_json::from_slice(
        &fs::read(opencode_dir.join("braintrust.json")).expect("read OpenCode settings"),
    )
    .expect("parse OpenCode settings");
    assert_eq!(settings["trace_to_braintrust"], true);
    assert_eq!(settings["route"]["auth"]["profile"], "work");
    assert_eq!(settings["route"]["auth"]["org_name"], "acme");
    assert_eq!(
        settings["route"]["destination"]["project_name"],
        "agent-traces"
    );
}

#[test]
fn trace_setup_honors_global_json() {
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let stdout = bt_trace_command(config_home.path(), "test-profile", "test-org")
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .args([
            "trace",
            "setup",
            "opencode",
            "--project",
            "agent-traces",
            "--json",
        ])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let output: serde_json::Value =
        serde_json::from_slice(&stdout).expect("trace setup emits JSON");
    assert_eq!(output["command"], "install");
    assert_eq!(output["scope"], "user");
    assert_eq!(output["source"], "opencode");
    assert_eq!(output["display_name"], "OpenCode");
    assert_eq!(output["restart_required"], true);
    assert_eq!(
        output["settings_path"],
        config_home
            .path()
            .join("opencode/braintrust.json")
            .to_string_lossy()
            .as_ref()
    );
}

#[test]
fn trace_install_can_be_disabled_by_default() {
    let home = tempfile::tempdir().unwrap();
    let config = tempfile::tempdir().unwrap();
    let settings = config.path().join("tracing.json");
    bt_trace_command(config.path(), "test-profile", "test-org")
        .env("HOME", home.path())
        .env("BRAINTRUST_DAEMON_CONFIG", &settings)
        .args([
            "trace",
            "install",
            "opencode",
            "--disable",
            "--project",
            "agent-traces",
            "--no-input",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Tracing is disabled by default"));
    let settings: serde_json::Value = serde_json::from_slice(&fs::read(settings).unwrap()).unwrap();
    assert_eq!(settings["trace_to_braintrust"], false);
    assert_eq!(
        settings["route"]["destination"]["project_name"],
        "agent-traces"
    );
}

#[test]
fn trace_doctor_reports_effective_project_settings() {
    let home = tempfile::tempdir().unwrap();
    let config = tempfile::tempdir().unwrap();
    let repo = tempfile::tempdir().unwrap();
    let settings = config.path().join("tracing.json");
    fs::create_dir(repo.path().join(".git")).unwrap();
    fs::create_dir(repo.path().join(".claude")).unwrap();
    let project = repo.path().join(".braintrust.json");
    fs::write(&settings, r#"{"trace_to_braintrust":false,"route":{"auth":{"source":"environment"},"destination":{"type":"project_logs","project_name":"global"}}}"#).unwrap();
    fs::write(
        &project,
        r#"{"trace_to_braintrust":true,"project":"local"}"#,
    )
    .unwrap();
    let result = bt_trace_environment_command(config.path())
        .env("HOME", home.path())
        .env("BRAINTRUST_DAEMON_CONFIG", &settings)
        .current_dir(repo.path())
        .args(["trace", "doctor", "claude", "--json"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let output: serde_json::Value = serde_json::from_slice(&result).unwrap();
    assert_eq!(output["enabled"], true);
    assert_eq!(
        output["project_settings_path"],
        project.canonicalize().unwrap().to_string_lossy().as_ref()
    );
    assert_eq!(output["route"]["destination"]["project_name"], "local");
    assert!(output["project_settings_fields"]
        .as_array()
        .unwrap()
        .contains(&serde_json::json!("trace_to_braintrust")));
}

#[test]
fn project_setup_uses_only_explicit_global_selections() {
    let repo = tempfile::tempdir().unwrap();
    let home = tempfile::tempdir().unwrap();
    let config = tempfile::tempdir().unwrap();
    fs::create_dir(repo.path().join(".git")).unwrap();
    fs::create_dir(repo.path().join("nested")).unwrap();
    let path = repo.path().join(".braintrust.json");
    let run = |args: &[&str]| {
        bt_trace_command(config.path(), "environment-profile", "environment-org")
            .env("HOME", home.path())
            .env("BRAINTRUST_DEFAULT_PROJECT", "environment-project")
            .current_dir(repo.path().join("nested"))
            .args(args)
            .assert()
            .success();
        serde_json::from_slice::<serde_json::Value>(&fs::read(&path).unwrap()).unwrap()
    };
    assert_eq!(
        run(&["trace", "install", "claude", "--scope", "project"]),
        serde_json::json!({"trace_to_braintrust":true})
    );
    assert!(!repo.path().join(".claude/braintrust.json").exists());
    let stdout = bt_trace_command(config.path(), "environment-profile", "environment-org")
        .env("HOME", home.path())
        .current_dir(repo.path())
        .args(["trace", "install", "claude", "--scope", "project", "--json"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let output: serde_json::Value = serde_json::from_slice(&stdout).unwrap();
    assert!(output["warnings"][0]
        .as_str()
        .unwrap()
        .contains("Each user"));
    assert_eq!(output["applies_to_all_agents"], true);
    assert_eq!(
        run(&[
            "trace",
            "enable",
            "claude",
            "--scope",
            "project",
            "--profile",
            "chosen-profile",
            "--org",
            "chosen-org",
            "--project",
            "chosen-project"
        ]),
        serde_json::json!({"trace_to_braintrust":true,"profile":"chosen-profile","org_name":"chosen-org","project":"chosen-project"})
    );
    assert_eq!(
        run(&["trace", "disable", "claude", "--scope", "project"])["project"],
        "chosen-project"
    );
    fs::create_dir(repo.path().join("plugins")).unwrap();
    fs::write(
        repo.path().join("plugins/redact.mjs"),
        "export default span => span",
    )
    .unwrap();
    let configured = run(&[
        "trace",
        "install",
        "claude",
        "--scope",
        "project",
        "--plugin",
        "plugins/redact.mjs",
        "--no-inherit-plugins",
    ]);
    assert_eq!(configured["inherit_plugins"], false);
    assert_eq!(
        configured["route"]["span_plugins"],
        serde_json::json!(["plugins/redact.mjs"])
    );
    let restored = run(&[
        "trace",
        "enable",
        "claude",
        "--scope",
        "project",
        "--inherit-plugins",
    ]);
    assert_eq!(restored["inherit_plugins"], true);
    assert_eq!(
        restored["route"]["span_plugins"],
        serde_json::json!(["plugins/redact.mjs"])
    );
    let user = config.path().join("user-settings.json");
    fs::write(&user, r#"{"trace_to_braintrust":true}"#).unwrap();
    let mut project: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    project["unrelated"] = serde_json::json!({"preserve": false});
    fs::write(&path, project.to_string()).unwrap();
    bt_trace_command(config.path(), "environment-profile", "environment-org")
        .env("HOME", home.path())
        .env("BRAINTRUST_DAEMON_CONFIG", &user)
        .current_dir(repo.path())
        .args(["trace", "uninstall", "claude", "--scope", "project"])
        .assert()
        .success()
        .stdout(predicate::str::contains("all agents"));
    assert!(!path.exists());
    assert!(!repo.path().join(".braintrust.jsonlock").exists());
    assert!(user.exists());
    bt_trace_command(config.path(), "environment-profile", "environment-org")
        .env("HOME", home.path())
        .current_dir(repo.path())
        .args(["trace", "uninstall", "cursor", "--scope", "project"])
        .assert()
        .success();
}

#[cfg(unix)]
#[test]
fn trace_doctor_reports_saved_profile_provenance_without_credentials() {
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let bin_dir = tempfile::tempdir().expect("bin tempdir");
    let log = tempfile::NamedTempFile::new().expect("setup log");
    write_agent_cli(
        &bin_dir.path().join("codex"),
        r#"{"marketplaces":[]}"#,
        r#"{"installed":[]}"#,
    );

    bt_trace_command(config_home.path(), "test-profile", "test-org")
        .env("HOME", home.path())
        .env("PATH", bin_dir.path())
        .env("AGENT_SETUP_LOG", log.path())
        .args(["trace", "enable", "codex", "--project", "agent-traces"])
        .assert()
        .success();

    let output = bt_trace_command(config_home.path(), "test-profile", "test-org")
        .env("HOME", home.path())
        .args(["trace", "doctor", "codex", "--json"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let doctor: serde_json::Value =
        serde_json::from_slice(&output).expect("trace doctor emits JSON");
    assert_eq!(doctor["command"], "doctor");
    assert_eq!(doctor["source"], "codex");
    assert_eq!(doctor["enabled"], true);
    assert_eq!(doctor["auth"]["status"], "ready");
    assert_eq!(doctor["auth"]["source"], "saved_profile");
    assert_eq!(doctor["auth"]["kind"], "api_key");
    assert_eq!(doctor["auth"]["profile"], "test-profile");
    assert!(!String::from_utf8(output)
        .expect("UTF-8 doctor output")
        .contains("test-api-key"));
}

#[cfg(unix)]
#[test]
fn trace_setup_pi_installs_the_npm_extension_and_selected_route() {
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let bin_dir = tempfile::tempdir().expect("bin tempdir");
    let state_dir = tempfile::tempdir().expect("state tempdir");
    let log = state_dir.path().join("pi.log");
    write_agent_cli(&bin_dir.path().join("pi"), "{}", "{}");

    bt_trace_command(config_home.path(), "test-profile", "test-org")
        .env("HOME", home.path())
        .env("PATH", bin_dir.path())
        .env("AGENT_SETUP_LOG", &log)
        .args(["trace", "setup", "pi", "--project", "pi-traces"])
        .assert()
        .success()
        .stdout(predicate::str::contains("installed for Pi"));

    assert_eq!(
        fs::read_to_string(log).expect("read Pi calls").trim(),
        "install npm:@braintrust/pi-extension"
    );
    let settings: serde_json::Value = serde_json::from_slice(
        &fs::read(home.path().join(".pi/agent/braintrust.json")).expect("read Pi settings"),
    )
    .expect("parse Pi settings");
    assert_eq!(settings["trace_to_braintrust"], true);
    assert_eq!(
        settings["route"]["destination"]["project_name"],
        "pi-traces"
    );
}

#[cfg(unix)]
#[test]
fn trace_setup_keeps_each_agents_persistent_selection_independent() {
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let bin_dir = tempfile::tempdir().expect("bin tempdir");
    let log = tempfile::NamedTempFile::new().expect("setup log");
    write_agent_cli(
        &bin_dir.path().join("codex"),
        r#"{"marketplaces":[]}"#,
        r#"{"installed":[]}"#,
    );

    bt_trace_command(config_home.path(), "test-profile", "test-org")
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .env("PATH", bin_dir.path())
        .env("AGENT_SETUP_LOG", log.path())
        .args(["trace", "setup", "codex", "--project", "codex-project"])
        .assert()
        .success();
    bt_trace_command(config_home.path(), "test-profile", "test-org")
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .args([
            "trace",
            "setup",
            "opencode",
            "--project",
            "opencode-project",
        ])
        .assert()
        .success();

    let codex: serde_json::Value = serde_json::from_slice(
        &fs::read(home.path().join(".codex/braintrust.json")).expect("read Codex settings"),
    )
    .expect("parse Codex settings");
    let opencode: serde_json::Value = serde_json::from_slice(
        &fs::read(config_home.path().join("opencode/braintrust.json"))
            .expect("read OpenCode settings"),
    )
    .expect("parse OpenCode settings");
    assert_eq!(
        codex["route"]["destination"]["project_name"],
        "codex-project"
    );
    assert_eq!(
        opencode["route"]["destination"]["project_name"],
        "opencode-project"
    );
}

#[test]
fn scorers_create_help_includes_llm_judge_configuration() {
    bt_command()
        .args(["scorers", "create", "--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains("--messages <SOURCE>"))
        .stdout(predicate::str::contains("--model"))
        .stdout(predicate::str::contains("--temperature"))
        .stdout(predicate::str::contains("--max-tokens"))
        .stdout(predicate::str::contains("--top-p"))
        .stdout(predicate::str::contains("--frequency-penalty"))
        .stdout(predicate::str::contains("--presence-penalty"))
        .stdout(predicate::str::contains("--stop-sequence"))
        .stdout(predicate::str::contains("--tool-choice"))
        .stdout(predicate::str::contains("--reasoning-effort"))
        .stdout(predicate::str::contains("--verbosity"))
        .stdout(predicate::str::contains("--service-tier <TIER>"))
        .stdout(predicate::str::contains("--use-cache"))
        .stdout(predicate::str::contains("--response-format"))
        .stdout(predicate::str::contains("--template-format"))
        .stdout(predicate::str::contains("--choice-scores"))
        .stdout(predicate::str::contains("--classifications"))
        .stdout(predicate::str::contains("--use-cot"))
        .stdout(predicate::str::contains("--pass-threshold"))
        .stdout(predicate::str::contains("--metadata"))
        .stdout(predicate::str::contains("--if-exists"))
        .stdout(predicate::str::contains("TypeScript: projects.create"))
        .stdout(predicate::str::contains("Python:     projects.create"))
        .stdout(predicate::str::contains("bt functions push scorer.ts"))
        .stdout(predicate::str::contains("bt functions push scorer.py"));
}

#[test]
fn topics_report_help_accepts_global_org_short_conflict_free() {
    bt_command()
        .args([
            "topics",
            "report",
            "--profile",
            "test-profile",
            "--id",
            "fn_123",
            "--help",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("--id"))
        .stdout(predicate::str::contains("--output"));
}

#[test]
fn custom_views_help_accepts_push_trace_and_dataset_subcommands() {
    bt_command()
        .args(["custom-views", "--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains("push"))
        .stdout(predicate::str::contains("trace"))
        .stdout(predicate::str::contains("dataset"));
}

#[test]
fn custom_views_replaces_old_views_command() {
    bt_command()
        .args(["views", "--help"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("unrecognized subcommand"));
    bt_command()
        .args(["custom-views", "push", "--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "BRAINTRUST_CUSTOM_VIEWS_PUSH_FILES",
        ));
}

#[test]
fn custom_views_rejects_trace_and_dataset_aliases() {
    for alias in ["traces", "datasets"] {
        bt_command()
            .args(["custom-views", alias, "--help"])
            .assert()
            .failure();
    }
}

#[test]
fn custom_views_trace_help_lists_bootstrap_and_preview() {
    bt_command()
        .args(["custom-views", "trace", "--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains("bootstrap"))
        .stdout(predicate::str::contains("preview"));
}

#[test]
fn custom_views_dataset_help_lists_bootstrap_and_preview() {
    bt_command()
        .args(["custom-views", "dataset", "--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains("bootstrap"))
        .stdout(predicate::str::contains("preview"));
}

#[test]
fn custom_views_push_help_lists_custom_view_flags() {
    bt_command()
        .args(["custom-views", "push", "--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains("--if-exists"));
}

#[test]
fn custom_views_trace_preview_help_lists_trace_selectors() {
    bt_command()
        .args(["custom-views", "trace", "preview", "--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains("--trace-id"))
        .stdout(predicate::str::contains("--url"))
        .stdout(predicate::str::contains("--dataset").not())
        .stdout(predicate::str::contains("--row-index").not());
}

#[test]
fn custom_views_dataset_preview_help_lists_dataset_selectors() {
    bt_command()
        .args(["custom-views", "dataset", "preview", "--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains("--dataset"))
        .stdout(predicate::str::contains("--trace-id").not())
        .stdout(predicate::str::contains("--url").not())
        .stdout(predicate::str::contains("--row-index"));
}

#[test]
fn custom_views_preview_hidden_aggregate_command_is_removed() {
    bt_command()
        .args(["custom-views", "preview", "--help"])
        .assert()
        .failure();
}

#[test]
fn custom_views_trace_bootstrap_creates_starter_file() {
    let dir = tempfile::tempdir().expect("tempdir");

    bt_command()
        .current_dir(dir.path())
        .args(["custom-views", "trace", "bootstrap", "Trace Review"])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "braintrust-custom-views/trace-review.trace-view.tsx",
        ))
        .stdout(predicate::str::contains(
            "braintrust-custom-views/tsconfig.json",
        ));

    let contents = fs::read_to_string(
        dir.path()
            .join("braintrust-custom-views/trace-review.trace-view.tsx"),
    )
    .expect("read starter view");
    assert!(contents.contains("export default customTraceView"));
    assert!(contents.contains(r#"name: "Trace Review""#));
    assert!(contents.contains(r#"slug: "trace-review""#));
    assert!(contents.contains("({ trace, span, selectSpan }) => {"));
    assert!(contents.contains("onChange={(event) => selectSpan?.(event.target.value)}"));
    assert!(!contents.contains("function StarterTraceView"));
    assert!(!contents.contains("StarterTraceView,"));
    assert!(!contents.contains("trace: { spanOrder: string[] }"));
    assert!(!contents.contains("event:"));
    assert!(!contents.contains(r#"from "react""#));
    assert!(!contents.contains("component: StarterTraceView"));

    let tsconfig = fs::read_to_string(dir.path().join("braintrust-custom-views/tsconfig.json"))
        .expect("read custom view tsconfig");
    assert!(tsconfig.contains(r#""jsx": "react-jsx""#));
    assert!(tsconfig.contains(r#""moduleResolution": "Bundler""#));
    assert!(tsconfig.contains(r#""noEmit": true"#));
    assert!(tsconfig.contains(r#""allowJs": true"#));
    assert!(tsconfig.contains(r#""**/*.view.tsx""#));
    assert!(tsconfig.contains(r#""**/*.view.jsx""#));
    assert!(tsconfig.contains(r#""**/*-view.tsx""#));
    assert!(tsconfig.contains(r#""**/*-view.jsx""#));
    assert!(tsconfig.contains(r#""**/*.d.ts""#));
}

#[test]
fn custom_views_bootstrap_accepts_named_and_env_names_with_positional_precedence() {
    for kind in ["trace", "dataset"] {
        for (inputs, expected) in [
            (vec!["--name", "Flag View"], "Flag View"),
            (vec![], "Env View"),
            (
                vec!["Positional View", "--name", "Flag View"],
                "Positional View",
            ),
            (vec!["Positional View"], "Positional View"),
        ] {
            let dir = tempfile::tempdir().expect("tempdir");
            bt_command()
                .current_dir(dir.path())
                .env("BRAINTRUST_CUSTOM_VIEWS_BOOTSTRAP_NAME", "Env View")
                .args(["custom-views", kind, "bootstrap"])
                .args(inputs)
                .args(["--file", "test.view.tsx"])
                .assert()
                .success();

            let contents =
                fs::read_to_string(dir.path().join("test.view.tsx")).expect("read starter view");
            assert!(contents.contains(&format!("name: {expected:?}")));
        }
    }
}

#[test]
fn custom_views_preview_accepts_named_and_env_paths_with_positional_precedence() {
    for kind in ["trace", "dataset"] {
        for (inputs, expected) in [
            (vec!["--file", "flag.view.tsx"], "flag.view.tsx"),
            (vec!["--path", "alias.view.tsx"], "alias.view.tsx"),
            (vec![], "env.view.tsx"),
            (
                vec!["positional.view.tsx", "--file", "flag.view.tsx"],
                "positional.view.tsx",
            ),
            (vec!["positional.view.tsx"], "positional.view.tsx"),
        ] {
            let dir = tempfile::tempdir().expect("tempdir");
            bt_command()
                .current_dir(dir.path())
                .env("BRAINTRUST_CUSTOM_VIEWS_PREVIEW_FILE", "env.view.tsx")
                .args(["custom-views", kind, "preview"])
                .args(inputs)
                .assert()
                .failure()
                .stderr(predicate::str::contains(format!(
                    "custom view file not found: {expected}"
                )));
        }
    }
}

#[test]
fn custom_views_bootstrap_and_preview_require_primary_inputs() {
    for kind in ["trace", "dataset"] {
        for command in ["bootstrap", "preview"] {
            bt_command()
                .env_remove("BRAINTRUST_CUSTOM_VIEWS_BOOTSTRAP_NAME")
                .env_remove("BRAINTRUST_CUSTOM_VIEWS_PREVIEW_FILE")
                .args(["custom-views", kind, command])
                .assert()
                .failure()
                .stderr(predicate::str::contains(
                    "required arguments were not provided",
                ));
        }
    }
}

#[cfg(unix)]
#[test]
fn custom_views_trace_preview_explicit_project_id_skips_stale_default_project() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let (app_url, login_server) = serve_login_once();
    fs::write(
        dir.path().join("test.view.tsx"),
        "export default () => null;",
    )
    .expect("write view");
    // An occupied port stops preview after context resolution without starting
    // a long-running server. A stale-project lookup would fail before binding.
    let occupied_port = TcpListener::bind("127.0.0.1:0").expect("bind occupied port");
    let port = occupied_port.local_addr().unwrap().port().to_string();
    let mut cmd = bt_command();
    clear_braintrust_auth_env(&mut cmd);
    cmd.current_dir(dir.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .env("BRAINTRUST_API_KEY", "test-api-key")
        .env("BRAINTRUST_ORG_NAME", "test-org")
        .env("BRAINTRUST_DEFAULT_PROJECT", "stale-test-project")
        .args([
            "custom-views",
            "trace",
            "preview",
            "--file",
            "test.view.tsx",
            "--app-url",
            &app_url,
            "--api-url",
            &app_url,
            "--project-id",
            "proj_test",
            "--trace-id",
            "root-span",
            "--port",
            &port,
            "--no-open",
        ])
        .timeout(std::time::Duration::from_secs(10))
        .assert()
        .failure()
        .stderr(predicate::str::contains("failed to bind preview server"));
    login_server.join().expect("login server thread");
}

#[test]
fn custom_views_dataset_bootstrap_creates_starter_file_with_dataset_name() {
    let dir = tempfile::tempdir().expect("tempdir");

    bt_command()
        .current_dir(dir.path())
        .args([
            "custom-views",
            "dataset",
            "bootstrap",
            "Dataset Review",
            "--dataset",
            "test-dataset",
            "--file",
            "custom.dataset.view.tsx",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("custom.dataset.view.tsx"));

    let contents =
        fs::read_to_string(dir.path().join("custom.dataset.view.tsx")).expect("read starter view");
    assert!(contents.contains("export default customDatasetView"));
    assert!(contents.contains(r#"name: "Dataset Review""#));
    assert!(contents.contains(r#"slug: "dataset-review""#));
    assert!(contents.contains(r#"dataset: { name: "test-dataset" }"#));
    assert!(contents.contains("({ id, input, expected, metadata, tags = [] }) => {"));
    assert!(!contents.contains("function StarterDatasetView"));
    assert!(!contents.contains("StarterDatasetView,"));
    assert!(!contents.contains("id: string;"));
    assert!(!contents.contains(r#"from "react""#));
    assert!(!contents.contains("component: StarterDatasetView"));

    let tsconfig =
        fs::read_to_string(dir.path().join("tsconfig.json")).expect("read custom view tsconfig");
    assert!(tsconfig.contains(r#""jsx": "react-jsx""#));
}

#[test]
fn custom_views_bootstrap_json_reports_tsconfig() {
    let dir = tempfile::tempdir().expect("tempdir");

    let output = bt_command()
        .current_dir(dir.path())
        .args([
            "custom-views",
            "--json",
            "trace",
            "bootstrap",
            "Trace Review",
        ])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let payload: serde_json::Value =
        serde_json::from_slice(&output).expect("parse bootstrap json output");

    assert_eq!(
        payload["path"],
        "braintrust-custom-views/trace-review.trace-view.tsx"
    );
    assert_eq!(
        payload["tsconfig_path"],
        "braintrust-custom-views/tsconfig.json"
    );
    assert_eq!(payload["tsconfig_created"], true);
    assert_eq!(payload["view_type"], "trace");
}

#[test]
fn custom_views_starters_typecheck_against_released_sdk() {
    // Keep the scaffold below the repo so TypeScript resolves the installed SDK
    // and React declarations exactly as it would in a user's project.
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let dir = tempfile::tempdir_in(root).expect("tempdir");
    for kind in ["trace", "dataset"] {
        bt_command()
            .current_dir(dir.path())
            .args(["custom-views", kind, "bootstrap", "Test View"])
            .assert()
            .success();
    }
    let output = std::process::Command::new("node")
        .arg(root.join("node_modules/typescript/bin/tsc"))
        .arg("-p")
        .arg(dir.path().join("braintrust-custom-views/tsconfig.json"))
        .output()
        .expect("typecheck starters");
    assert!(
        output.status.success(),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}

#[test]
fn custom_views_bootstrap_preserves_existing_tsconfig_without_force() {
    let dir = tempfile::tempdir().expect("tempdir");
    fs::create_dir_all(dir.path().join("custom")).expect("create custom view dir");
    fs::write(
        dir.path().join("custom/tsconfig.json"),
        "{ \"compilerOptions\": { \"jsx\": \"preserve\" } }\n",
    )
    .expect("write existing tsconfig");
    fs::write(
        dir.path().join("custom/custom-view-env.d.ts"),
        "declare const preserved: true;\n",
    )
    .expect("write existing types");

    bt_command()
        .current_dir(dir.path())
        .args([
            "custom-views",
            "trace",
            "bootstrap",
            "Trace Review",
            "--file",
            "custom",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Reused TypeScript config"));

    let tsconfig =
        fs::read_to_string(dir.path().join("custom/tsconfig.json")).expect("read tsconfig");
    assert_eq!(
        tsconfig,
        "{ \"compilerOptions\": { \"jsx\": \"preserve\" } }\n"
    );
    assert!(dir
        .path()
        .join("custom/trace-review.trace-view.tsx")
        .exists());
    let types =
        fs::read_to_string(dir.path().join("custom/custom-view-env.d.ts")).expect("read types");
    assert_eq!(types, "declare const preserved: true;\n");
}

#[test]
fn preprocessors_help_lists_push_bootstrap_preview_and_function_commands() {
    bt_command()
        .args(["preprocessors", "--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains("push"))
        .stdout(predicate::str::contains("bootstrap"))
        .stdout(predicate::str::contains("preview"))
        .stdout(predicate::str::contains("list"))
        .stdout(predicate::str::contains("delete"));
}

#[test]
fn preprocessors_push_help_lists_preprocessor_flags() {
    bt_command()
        .args(["preprocessors", "push", "--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains("--if-exists"))
        .stdout(predicate::str::contains(
            "BRAINTRUST_PREPROCESSORS_PUSH_FILES",
        ));
}

#[test]
fn preprocessors_preview_help_lists_trace_selectors() {
    bt_command()
        .args(["preprocessors", "preview", "--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains("--trace-id"))
        .stdout(predicate::str::contains("--export <NAME>"))
        .stdout(predicate::str::contains("--url"))
        .stdout(predicate::str::contains("--project-id"));
}

#[test]
fn preprocessors_bootstrap_creates_starter_file() {
    let dir = tempfile::tempdir().expect("tempdir");

    bt_command()
        .current_dir(dir.path())
        .args(["preprocessors", "bootstrap", "Conversation Review"])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "braintrust-preprocessors/conversation-review.preprocessor.ts",
        ));

    let contents = fs::read_to_string(
        dir.path()
            .join("braintrust-preprocessors/conversation-review.preprocessor.ts"),
    )
    .expect("read starter preprocessor");
    assert!(contents.contains("export const preprocessor = customPreprocessor("));
    assert!(contents.contains(r#"name: "Conversation Review""#));
    assert!(contents.contains(r#"slug: "conversation-review""#));
    assert!(contents.contains("return null;"));
}

#[test]
fn preprocessors_bootstrap_accepts_named_and_env_names_with_positional_precedence() {
    for (inputs, expected) in [
        (vec!["--name", "Flag Preprocessor"], "Flag Preprocessor"),
        (vec![], "Env Preprocessor"),
        (
            vec!["Positional Preprocessor", "--name", "Flag Preprocessor"],
            "Positional Preprocessor",
        ),
        (vec!["Positional Preprocessor"], "Positional Preprocessor"),
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        bt_command()
            .current_dir(dir.path())
            .env(
                "BRAINTRUST_PREPROCESSORS_BOOTSTRAP_NAME",
                "Env Preprocessor",
            )
            .args(["preprocessors", "bootstrap"])
            .args(inputs)
            .args(["--file", "test.preprocessor.ts"])
            .assert()
            .success();

        let contents = fs::read_to_string(dir.path().join("test.preprocessor.ts"))
            .expect("read starter preprocessor");
        assert!(contents.contains(&format!("name: {expected:?}")));
    }
}

#[test]
fn preprocessors_preview_accepts_named_and_env_paths_with_positional_precedence() {
    for (inputs, expected) in [
        (
            vec!["--file", "flag.preprocessor.ts"],
            "flag.preprocessor.ts",
        ),
        (
            vec!["--path", "alias.preprocessor.ts"],
            "alias.preprocessor.ts",
        ),
        (vec![], "env.preprocessor.ts"),
        (
            vec![
                "positional.preprocessor.ts",
                "--file",
                "flag.preprocessor.ts",
            ],
            "positional.preprocessor.ts",
        ),
        (
            vec!["positional.preprocessor.ts"],
            "positional.preprocessor.ts",
        ),
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        bt_command()
            .current_dir(dir.path())
            .env(
                "BRAINTRUST_PREPROCESSORS_PREVIEW_FILE",
                "env.preprocessor.ts",
            )
            .args(["preprocessors", "preview"])
            .args(inputs)
            .assert()
            .failure()
            .stderr(predicate::str::contains(format!(
                "preprocessor file not found: {expected}"
            )));
    }
}

#[test]
fn preprocessors_bootstrap_and_preview_require_primary_inputs() {
    for command in ["bootstrap", "preview"] {
        bt_command()
            .env_remove("BRAINTRUST_PREPROCESSORS_BOOTSTRAP_NAME")
            .env_remove("BRAINTRUST_PREPROCESSORS_PREVIEW_FILE")
            .args(["preprocessors", command])
            .assert()
            .failure()
            .stderr(predicate::str::contains(
                "required arguments were not provided",
            ));
    }
}

#[test]
fn preprocessors_bootstrap_json_reports_path() {
    let dir = tempfile::tempdir().expect("tempdir");

    let output = bt_command()
        .current_dir(dir.path())
        .args([
            "preprocessors",
            "--json",
            "bootstrap",
            "Conversation Review",
        ])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let payload: serde_json::Value =
        serde_json::from_slice(&output).expect("parse bootstrap json output");

    assert_eq!(
        payload["path"],
        "braintrust-preprocessors/conversation-review.preprocessor.ts"
    );
}

#[test]
fn preprocessors_bootstrap_requires_force_to_overwrite() {
    let dir = tempfile::tempdir().expect("tempdir");
    fs::write(
        dir.path().join("test.preprocessor.ts"),
        "old preprocessor\n",
    )
    .expect("write preprocessor");

    bt_command()
        .current_dir(dir.path())
        .args([
            "preprocessors",
            "bootstrap",
            "Test",
            "--file",
            "test.preprocessor.ts",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains("Use --force to overwrite"));
    bt_command()
        .current_dir(dir.path())
        .args([
            "preprocessors",
            "bootstrap",
            "Test",
            "--file",
            "test.preprocessor.ts",
            "--force",
        ])
        .assert()
        .success();

    let contents =
        fs::read_to_string(dir.path().join("test.preprocessor.ts")).expect("read preprocessor");
    assert!(contents.contains("export const preprocessor = customPreprocessor("));
}

#[test]
fn preprocessors_starter_typechecks() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let dir = tempfile::tempdir_in(root).expect("tempdir");
    bt_command()
        .current_dir(dir.path())
        .args(["preprocessors", "bootstrap", "Test Preprocessor"])
        .assert()
        .success();
    let output = std::process::Command::new("node")
        .arg(root.join("node_modules/typescript/bin/tsc"))
        .args([
            "--noEmit",
            "--strict",
            "--target",
            "es2022",
            "--module",
            "esnext",
            "--moduleResolution",
            "bundler",
        ])
        .arg(
            dir.path()
                .join("braintrust-preprocessors/test-preprocessor.preprocessor.ts"),
        )
        .output()
        .expect("typecheck starter");
    assert!(
        output.status.success(),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}

#[test]
fn scorers_create_help_lists_preprocessor_sources() {
    bt_command()
        .args(["scorers", "create", "--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains("--preprocessor <SOURCE>"))
        .stdout(predicate::str::contains("--preprocessor-export <NAME>"))
        .stdout(predicate::str::contains("global:<NAME>"));
}

#[test]
fn custom_views_bootstrap_force_overwrites_view_and_tsconfig() {
    let dir = tempfile::tempdir().expect("tempdir");
    fs::create_dir_all(dir.path().join("custom")).expect("create custom view dir");
    fs::write(
        dir.path().join("custom/trace-review.trace-view.tsx"),
        "old view\n",
    )
    .expect("write view");
    fs::write(
        dir.path().join("custom/tsconfig.json"),
        "{ \"compilerOptions\": { \"jsx\": \"preserve\" } }\n",
    )
    .expect("write existing tsconfig");
    fs::write(
        dir.path().join("custom/custom-view-env.d.ts"),
        "declare const preserved: true;\n",
    )
    .expect("write existing types");

    bt_command()
        .current_dir(dir.path())
        .args([
            "custom-views",
            "trace",
            "bootstrap",
            "Trace Review",
            "--file",
            "custom",
            "--force",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Updated TypeScript config"));

    let contents = fs::read_to_string(dir.path().join("custom/trace-review.trace-view.tsx"))
        .expect("read starter view");
    assert!(contents.contains("export default customTraceView"));

    let tsconfig =
        fs::read_to_string(dir.path().join("custom/tsconfig.json")).expect("read tsconfig");
    assert!(tsconfig.contains(r#""jsx": "react-jsx""#));
    assert!(!tsconfig.contains(r#""jsx": "preserve""#));
    let types =
        fs::read_to_string(dir.path().join("custom/custom-view-env.d.ts")).expect("read types");
    assert_eq!(types, "declare const preserved: true;\n");
}

#[test]
fn status_quiet_and_verbose_conflict() {
    bt_command()
        .args(["status", "--quiet", "--verbose"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("cannot be used with"));
}

#[test]
fn status_honors_clustered_context_flags_and_their_source() {
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let work = tempfile::tempdir().expect("work tempdir");
    for flags in [
        vec!["-qo", "test-org", "-ptest-project"],
        vec!["-vo", "test-org", "-ptest-project"],
        vec!["-otest-org", "-qptest-project"],
        vec!["--org=test-org", "--project=test-project"],
        vec![],
    ] {
        let explicit = !flags.is_empty();
        let mut cmd = bt_command();
        clear_braintrust_auth_env(&mut cmd);
        let stdout = cmd
            .current_dir(work.path())
            .env("HOME", home.path())
            .env("XDG_CONFIG_HOME", config_home.path())
            .env(
                "BRAINTRUST_ORG_NAME",
                if explicit { "env-org" } else { "test-org" },
            )
            .env(
                "BRAINTRUST_DEFAULT_PROJECT",
                if explicit {
                    "env-project"
                } else {
                    "test-project"
                },
            )
            .arg("status")
            .args(flags)
            .arg("--json")
            .assert()
            .success()
            .get_output()
            .stdout
            .clone();
        let output: serde_json::Value = serde_json::from_slice(&stdout).expect("status emits JSON");
        assert_eq!(output["org"], "test-org");
        assert_eq!(output["project"], "test-project");
        assert_eq!(output["source"], if explicit { "cli" } else { "env" });
    }
}

#[test]
fn status_json_keeps_local_org_when_global_profile_has_different_org() {
    let repo = make_git_repo();
    fs::create_dir_all(repo.path().join(".bt")).expect("create local bt dir");
    fs::write(
        repo.path().join(".bt/config.json"),
        r#"{"profile":null,"org":"local-org","project":"local-project","project_id":null}"#,
    )
    .expect("write local config");

    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let global_bt_dir = config_home.path().join("bt");
    fs::create_dir_all(&global_bt_dir).expect("create global bt dir");
    fs::write(
        global_bt_dir.join("config.json"),
        r#"{"profile":"default-profile","org":"profile-org"}"#,
    )
    .expect("write global config");
    write_auth_store(config_home.path(), &[("default-profile", "profile-org")]);

    let mut cmd = bt_command();
    clear_braintrust_auth_env(&mut cmd);
    cmd.current_dir(repo.path())
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .args(["status", "--json"])
        .assert()
        .success()
        .stdout(predicate::str::contains(r#""org":"local-org""#))
        .stdout(predicate::str::contains(r#""project":"local-project""#))
        .stdout(predicate::str::contains(r#""profile":"default-profile""#))
        .stdout(predicate::str::contains(r#""org":"profile-org""#).not());
}

#[test]
fn setup_quiet_and_verbose_conflict() {
    bt_command()
        .args([
            "setup",
            "--quiet",
            "--verbose",
            "--no-instrument",
            "--global",
            "--agent",
            "codex",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains("cannot be used with"));
}

#[test]
fn setup_instrument_accepts_no_workflow_flag() {
    bt_command()
        .args(["setup", "instrument", "--no-workflow", "--help"])
        .assert()
        .success();
}

#[test]
fn setup_instrument_accepts_deprecated_agents_alias() {
    bt_command()
        .args(["setup", "instrument", "--agents", "codex", "--help"])
        .assert()
        .success();
}

#[test]
fn util_version_to_time_accepts_pagination_key_with_utc() {
    bt_command()
        .args([
            "util",
            "version",
            "to-time",
            "p07639577379371417602",
            "--utc",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("2026-05-14T03:01:58Z"));
}

#[test]
fn util_version_from_time_can_output_pagination_key() {
    bt_command()
        .args([
            "util",
            "version",
            "from-time",
            "2026-05-14T08:00:09-07:00",
            "--pagination-key",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("p07639762451734462464"));
}

#[test]
fn setup_uses_codex_detected_on_path_without_explicit_agent() {
    let repo = make_git_repo();
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let bin_dir = tempfile::tempdir().expect("bin tempdir");
    write_executable(&bin_dir.path().join("codex"));

    let mut cmd = bt_command();
    clear_braintrust_auth_env(&mut cmd);
    cmd.current_dir(repo.path())
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .env("PATH", bin_dir.path())
        .args(["setup", "skills", "--global", "--no-workflow", "--no-input"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Selected agents: codex").not());

    assert!(home
        .path()
        .join(".agents/skills/braintrust/SKILL.md")
        .exists());
}

#[test]
fn setup_uses_gemini_detected_on_path_without_explicit_agent() {
    let repo = make_git_repo();
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let bin_dir = tempfile::tempdir().expect("bin tempdir");
    write_executable(&bin_dir.path().join("gemini"));

    let mut cmd = bt_command();
    clear_braintrust_auth_env(&mut cmd);
    cmd.current_dir(repo.path())
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .env("PATH", bin_dir.path())
        .args(["setup", "skills", "--global", "--no-workflow", "--no-input"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Selected agents: gemini").not());

    assert!(home
        .path()
        .join(".agents/skills/braintrust/SKILL.md")
        .exists());
}

#[test]
fn setup_uses_qwen_detected_on_path_without_explicit_agent() {
    let repo = make_git_repo();
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let bin_dir = tempfile::tempdir().expect("bin tempdir");
    write_executable(&bin_dir.path().join("qwen"));

    let mut cmd = bt_command();
    clear_braintrust_auth_env(&mut cmd);
    cmd.current_dir(repo.path())
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .env("PATH", bin_dir.path())
        .args(["setup", "skills", "--global", "--no-workflow", "--no-input"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Selected agents: qwen").not());

    assert!(home
        .path()
        .join(".agents/skills/braintrust/SKILL.md")
        .exists());
}

#[test]
fn setup_uses_copilot_detected_on_path_without_explicit_agent() {
    let repo = make_git_repo();
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let bin_dir = tempfile::tempdir().expect("bin tempdir");
    write_executable(&bin_dir.path().join("copilot"));

    let mut cmd = bt_command();
    clear_braintrust_auth_env(&mut cmd);
    cmd.current_dir(repo.path())
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .env("PATH", bin_dir.path())
        .args(["setup", "skills", "--global", "--no-workflow", "--no-input"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Selected agents: copilot").not());

    assert!(home
        .path()
        .join(".agents/skills/braintrust/SKILL.md")
        .exists());
    assert!(home.path().join(".copilot/skills").exists());
}

#[test]
fn setup_verbose_prints_agent_summary() {
    let repo = make_git_repo();
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let bin_dir = tempfile::tempdir().expect("bin tempdir");
    write_executable(&bin_dir.path().join("codex"));

    let mut cmd = bt_command();
    clear_braintrust_auth_env(&mut cmd);
    cmd.current_dir(repo.path())
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .env("PATH", bin_dir.path())
        .args([
            "setup",
            "skills",
            "--verbose",
            "--global",
            "--no-workflow",
            "--no-input",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("Selected agents: codex"));
}

#[test]
fn setup_no_instrument_does_not_require_auth_in_git_repo() {
    let repo = make_git_repo();
    let nested = repo.path().join("nested");
    fs::create_dir_all(&nested).expect("create nested");

    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let bin_dir = tempfile::tempdir().expect("bin tempdir");
    write_executable(&bin_dir.path().join("codex"));

    let mut cmd = bt_command();
    clear_braintrust_auth_env(&mut cmd);
    cmd.current_dir(&nested)
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .env("PATH", bin_dir.path())
        .args([
            "setup",
            "--global",
            "--no-instrument",
            "--no-workflow",
            "--no-input",
        ])
        .assert()
        .success();
}

#[test]
fn setup_interactive_no_instrument_does_not_require_auth_in_git_repo() {
    let repo = make_git_repo();
    let nested = repo.path().join("nested");
    fs::create_dir_all(&nested).expect("create nested");

    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let bin_dir = tempfile::tempdir().expect("bin tempdir");
    write_executable(&bin_dir.path().join("codex"));

    let mut cmd = bt_command();
    clear_braintrust_auth_env(&mut cmd);
    cmd.current_dir(&nested)
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .env("PATH", bin_dir.path())
        .args([
            "setup",
            "--interactive",
            "--global",
            "--agent",
            "codex",
            "--skills",
            "--no-mcp",
            "--no-instrument",
            "--no-input",
        ])
        .assert()
        .success();
}

#[test]
fn setup_accepts_no_skill_alias() {
    bt_command()
        .args(["setup", "--no-skill", "--help"])
        .assert()
        .success();
}

#[test]
fn setup_mcp_only_requires_auth_in_non_interactive_mode() {
    let repo = make_git_repo();
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let bin_dir = tempfile::tempdir().expect("bin tempdir");
    write_executable(&bin_dir.path().join("codex"));
    write_auth_store(
        config_home.path(),
        &[("alpha", "alpha-org"), ("beta", "beta-org")],
    );

    let mut cmd = bt_command();
    clear_braintrust_auth_env(&mut cmd);
    cmd.current_dir(repo.path())
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .env("PATH", bin_dir.path())
        .args([
            "setup",
            "--global",
            "--mcp",
            "--no-skills",
            "--no-instrument",
            "--no-input",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "profile selection required in non-interactive mode",
        ));
}

#[test]
fn datasets_requires_profile_selection_when_multiple_profiles_exist() {
    let repo = make_git_repo();
    let home = tempfile::tempdir().expect("home tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    write_auth_store(
        config_home.path(),
        &[("alpha", "alpha-org"), ("beta", "beta-org")],
    );

    let mut cmd = bt_command();
    clear_braintrust_auth_env(&mut cmd);
    cmd.current_dir(repo.path())
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .args(["datasets", "--no-input"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("multiple auth profiles available"))
        .stderr(predicate::str::contains("--profile <NAME>"))
        .stderr(predicate::str::contains("alpha"))
        .stderr(predicate::str::contains("beta"));
}

#[test]
fn preprocessors_preview_export_flag_overrides_env() {
    let dir = tempfile::tempdir().expect("tempdir");
    fs::write(
        dir.path().join("test.preprocessor.ts"),
        r#"
import { customPreprocessor } from "braintrust/preprocessors";
export const first = customPreprocessor({ name: "First", slug: "test-first" }, () => null);
export const second = customPreprocessor({ name: "Second", slug: "test-second" }, () => null);
"#,
    )
    .expect("write definitions");
    for (flags, expected) in [
        (vec![], "env-missing"),
        (vec!["--export", "flag-missing"], "flag-missing"),
    ] {
        bt_command()
            .current_dir(dir.path())
            .env("BRAINTRUST_PREPROCESSORS_PREVIEW_EXPORT", "env-missing")
            .args(["preprocessors", "preview", "test.preprocessor.ts"])
            .args(flags)
            .assert()
            .failure()
            .stderr(predicate::str::contains(format!(
                "preprocessor export '{expected}' not found"
            )))
            .stderr(predicate::str::contains("--export <NAME>"));
    }
}

#[test]
fn scorers_preprocessor_export_requires_source() {
    bt_command()
        .args([
            "scorers",
            "create",
            "Test",
            "--model",
            "test-model",
            "--messages",
            "[]",
            "--preprocessor-export",
            "test",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains("--preprocessor <SOURCE>"));
}

// The runner fails the way `go run` does on a compile error: plain text on
// stderr, then exit 1. That output must reach the user even without a TTY.
#[cfg(unix)]
#[test]
fn eval_go_runner_failure_shows_runner_stderr() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().expect("tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    fs::write(dir.path().join("main.go"), "package main\n").expect("write main.go");
    let runner = dir.path().join("runner.sh");
    fs::write(
        &runner,
        "#!/bin/sh\necho 'main.go:4:2: undefined: undefinedThing' >&2\nexit 1\n",
    )
    .expect("write runner");
    let mut perms = fs::metadata(&runner).expect("metadata").permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&runner, perms).expect("chmod");

    let mut cmd = bt_command();
    clear_braintrust_auth_env(&mut cmd);
    cmd.current_dir(dir.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .args(["eval", "--no-send-logs", "--language", "go"])
        .args(["--runner", "./runner.sh", "main.go"])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "main.go:4:2: undefined: undefinedThing",
        ));
}

/// Absolute path to a real Go toolchain, or `None` when Go is not installed.
/// Resolved up front so tests can pin it via `BRAINTRUST_EVAL_GO_BIN` and stay
/// independent of version-manager shims that read the overridden config dirs.
fn real_go_binary() -> Option<std::path::PathBuf> {
    if !common::command_exists("go") {
        return None;
    }
    let output = std::process::Command::new("go")
        .args(["env", "GOROOT"])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let goroot = String::from_utf8(output.stdout).ok()?;
    let go = Path::new(goroot.trim())
        .join("bin")
        .join(format!("go{}", std::env::consts::EXE_SUFFIX));
    go.is_file().then_some(go)
}

// SDK-575: used to run silently and exit 0.
#[test]
fn eval_language_go_rejects_a_package_without_the_eval_runner() {
    let Some(go) = real_go_binary() else {
        eprintln!("skipping: no Go toolchain installed");
        return;
    };
    let module = tempfile::tempdir().expect("module tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    fs::write(
        module.path().join("go.mod"),
        "module example.test/goevals\n\ngo 1.21\n",
    )
    .expect("write go.mod");
    let package = module.path().join("cmd").join("a");
    fs::create_dir_all(&package).expect("create package dir");
    fs::write(package.join("main.go"), "package main\n\nfunc main() {}\n").expect("write main.go");

    let mut cmd = bt_command();
    clear_braintrust_auth_env(&mut cmd);
    cmd.current_dir(module.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .env("BRAINTRUST_EVAL_GO_BIN", &go)
        .args(["eval", "--no-send-logs", "--language", "go", "./cmd/a"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("does not import"))
        .stderr(predicate::str::contains(
            "github.com/braintrustdata/braintrust-sdk-go/evalrunner",
        ));
}

// SDK-576: bare `bt eval` used to say only "no eval files found" for every Go
// discovery failure. Outside a Go module it still should; inside one it names
// the cause.
#[test]
fn eval_bare_discovery_reports_the_go_failure_inside_a_module() {
    let config_home = tempfile::tempdir().expect("config tempdir");

    let not_go = tempfile::tempdir().expect("non-go tempdir");
    let mut cmd = bt_command();
    clear_braintrust_auth_env(&mut cmd);
    cmd.current_dir(not_go.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .env("BRAINTRUST_EVAL_GO_BIN", "/nonexistent/test-go")
        .args(["eval", "--no-send-logs"])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "no eval files found in directory: .\n",
        ))
        .stderr(predicate::str::contains("Go eval discovery").not());

    let module = tempfile::tempdir().expect("module tempdir");
    fs::write(
        module.path().join("go.mod"),
        "module example.com/test-goevals\n\ngo 1.21\n",
    )
    .expect("write go.mod");
    let package = module.path().join("cmd").join("a");
    fs::create_dir_all(&package).expect("create package dir");
    fs::write(package.join("main.go"), "package main\n\nfunc main() {}\n").expect("write main.go");

    let mut cmd = bt_command();
    clear_braintrust_auth_env(&mut cmd);
    cmd.current_dir(module.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .env("BRAINTRUST_EVAL_GO_BIN", "/nonexistent/test-go")
        .args(["eval", "--no-send-logs"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("Go eval discovery failed"))
        .stderr(predicate::str::contains(
            "failed to run `/nonexistent/test-go list -json`",
        ));

    // No toolchain at all: PATH points at an empty directory, in this child only.
    let empty_path = tempfile::tempdir().expect("empty PATH tempdir");
    let mut cmd = bt_command();
    clear_braintrust_auth_env(&mut cmd);
    cmd.current_dir(module.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .env_remove("BRAINTRUST_EVAL_GO_BIN")
        .env_remove("BRAINTRUST_EVAL_GO")
        .env_remove("GOROOT")
        .env("PATH", empty_path.path())
        .args(["eval", "--no-send-logs"])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "no JavaScript or Python eval files matched",
        ))
        .stderr(predicate::str::contains("No Go toolchain found"))
        .stderr(predicate::str::contains(
            "BRAINTRUST_EVAL_GO_BIN or BRAINTRUST_EVAL_GO",
        ));

    let Some(go) = real_go_binary() else {
        eprintln!("skipping real-toolchain case: no Go toolchain installed");
        return;
    };
    let mut cmd = bt_command();
    clear_braintrust_auth_env(&mut cmd);
    cmd.current_dir(module.path())
        .env("XDG_CONFIG_HOME", config_home.path())
        .env("BRAINTRUST_EVAL_GO_BIN", &go)
        .args(["eval", "--no-send-logs"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("found 1 Go package under ."))
        .stderr(predicate::str::contains(
            "github.com/braintrustdata/braintrust-sdk-go/evalrunner",
        ))
        .stderr(predicate::str::contains("bt eval --language go"));
}

// SDK-571: a prebuilt eval binary must run where no Go toolchain is installed,
// with no source paths, with a package directory, and next to nothing else.
#[test]
fn eval_runner_runs_a_prebuilt_go_binary_without_a_go_toolchain() {
    let Some(go) = real_go_binary() else {
        eprintln!("skipping: no Go toolchain installed to build the fixture");
        return;
    };
    let module = tempfile::tempdir().expect("module tempdir");
    let config_home = tempfile::tempdir().expect("config tempdir");
    let empty_path = tempfile::tempdir().expect("empty PATH tempdir");
    fs::write(
        module.path().join("go.mod"),
        "module example.com/test-goevals\n\ngo 1.25.0\n\nrequire github.com/braintrustdata/braintrust-sdk-go v0.17.0\n",
    )
    .expect("write go.mod");
    let package = module.path().join("cmd").join("a");
    fs::create_dir_all(&package).expect("create package dir");
    fs::write(
        package.join("main.go"),
        r#"package main

import (
	"context"

	"github.com/braintrustdata/braintrust-sdk-go/eval"
	"github.com/braintrustdata/braintrust-sdk-go/evalrunner"
)

func main() {
	r := evalrunner.New()
	evalrunner.RegisterEval(r, &eval.Eval[string, string]{
		Name:        "test-eval",
		ProjectName: "test-project",
		Task: eval.T(func(_ context.Context, input string) (string, error) {
			return input, nil
		}),
	})
	evalrunner.Main(r)
}
"#,
    )
    .expect("write main.go");

    // Fetching the SDK needs the module cache or the network; without either
    // the fixture cannot be built, which says nothing about bt.
    let tidy = std::process::Command::new(&go)
        .args(["mod", "tidy"])
        .current_dir(module.path())
        .output()
        .expect("run go mod tidy");
    assert!(
        tidy.status.success() || !common::in_ci(),
        "could not fetch Go SDK: {}",
        String::from_utf8_lossy(&tidy.stderr)
    );
    if !tidy.status.success() {
        eprintln!(
            "skipping: could not fetch the Go SDK: {}",
            String::from_utf8_lossy(&tidy.stderr)
        );
        return;
    }
    let build = std::process::Command::new(&go)
        .args(["build", "-o", "bin/evals", "./cmd/a"])
        .current_dir(module.path())
        .output()
        .expect("run go build");
    assert!(
        build.status.success(),
        "go build failed: {}",
        String::from_utf8_lossy(&build.stderr)
    );
    let binary_only = module.path().join("binary-only");
    fs::create_dir_all(&binary_only).expect("create binary-only dir");
    fs::copy(module.path().join("bin/evals"), binary_only.join("evals")).expect("copy binary");

    let cases: [(&Path, &[&str]); 4] = [
        (module.path(), &["--runner", "./bin/evals"]),
        (module.path(), &["--runner", "./bin/evals", "./cmd/a"]),
        (
            module.path(),
            &["--language", "go", "--runner", "./bin/evals", "./cmd/a"],
        ),
        (&binary_only, &["--runner", "./evals"]),
    ];
    for (dir, args) in cases {
        let mut cmd = bt_command();
        clear_braintrust_auth_env(&mut cmd);
        for key in [
            "GOROOT",
            "BRAINTRUST_EVAL_GO_BIN",
            "BRAINTRUST_EVAL_GO",
            "BT_EVAL_GO_BIN",
            "BT_EVAL_GO",
            "BRAINTRUST_EVAL_LANGUAGE",
            "BRAINTRUST_EVAL_RUNNER",
        ] {
            cmd.env_remove(key);
        }
        cmd.current_dir(dir)
            .env("XDG_CONFIG_HOME", config_home.path())
            .env("PATH", empty_path.path())
            .args(["eval", "--list", "--no-send-logs"])
            .args(args)
            .assert()
            .success()
            .stdout(predicate::str::contains("test-eval"));
    }
}

#[cfg(unix)]
#[test]
fn login_json_reports_the_selected_org() {
    let home = tempfile::tempdir().unwrap();
    let config = tempfile::tempdir().unwrap();
    let bin = tempfile::tempdir().unwrap();
    let (url, server) = serve_login_once();
    let mut cmd = bt_command_with_unavailable_credential_store(bin.path());
    let output = cmd
        .env("BRAINTRUST_API_KEY", "test-key")
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", config.path())
        .args([
            "login",
            "--save-env-api-key",
            "--profile",
            "test-profile",
            "--app-url",
            &url,
            "--json",
        ])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let result: serde_json::Value = serde_json::from_slice(&output).unwrap();
    assert_eq!(result["org"], "test-org");
    server.join().unwrap();
}

#[cfg(unix)]
#[test]
fn oauth_refresh_diagnostics_require_verbose() {
    for verbose in [false, true] {
        let home = tempfile::tempdir().unwrap();
        let config = tempfile::tempdir().unwrap();
        let bin = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let mut bytes = [0; 4096];
            let size = socket.read(&mut bytes).unwrap();
            assert!(String::from_utf8_lossy(&bytes[..size]).starts_with("POST /oauth/token "));
            let body = r#"{"access_token":"test-access-token","expires_in":3600}"#;
            write!(
                socket,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        });
        let auth_dir = config.path().join("bt");
        fs::create_dir_all(&auth_dir).unwrap();
        fs::write(auth_dir.join("auth.json"), serde_json::json!({"profiles":{"test-profile":{"auth_kind":"oauth","api_url":url,"oauth_client_id":"test-client"}}}).to_string()).unwrap();
        fs::write(
            auth_dir.join("secrets.json"),
            r#"{"secrets":{"oauth_refresh::test-profile":"test-refresh-token"}}"#,
        )
        .unwrap();
        let mut cmd = bt_command_with_unavailable_credential_store(bin.path());
        cmd.env("HOME", home.path())
            .env("XDG_CONFIG_HOME", config.path())
            .args(["login", "--refresh", "--profile", "test-profile", "--json"]);
        if verbose {
            cmd.arg("--verbose");
        }
        let output = cmd.assert().success().get_output().clone();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(
            stderr.contains("Refreshing OAuth token"),
            verbose,
            "{stderr}"
        );
        assert_eq!(
            stderr.contains("Cached access token expiry"),
            verbose,
            "{stderr}"
        );
        assert_eq!(
            stderr.contains("Refresh token rotation"),
            verbose,
            "{stderr}"
        );
        let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(result["status"], "ok");
        server.join().unwrap();
    }
}
