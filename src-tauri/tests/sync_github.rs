use cc_switch_lib::{GithubSyncConfig, SyncManager, SyncMode, SyncProviderKind, SyncSettings};
use rusqlite::Connection;
use std::fs;
use std::path::Path;
use tempfile::TempDir;
use uuid::Uuid;

fn required_env(key: &str) -> Option<String> {
    std::env::var(key).ok()
}

async fn cleanup_remote(repo: &str, branch: &str, path: &str, token: &str) {
    let content_url = format!("https://api.github.com/repos/{repo}/contents/{path}?ref={branch}");
    let client = reqwest::Client::builder()
        .user_agent("cc-switch-sync-test")
        .build()
        .expect("failed to build GitHub client");

    let resp = client
        .get(&content_url)
        .bearer_auth(token)
        .send()
        .await
        .ok();
    let sha: Option<String> = match resp {
        Some(r) if r.status().is_success() => r
            .json::<serde_json::Value>()
            .await
            .ok()
            .and_then(|v| v.get("sha").and_then(|s| s.as_str()).map(|s| s.to_string())),
        _ => None,
    };

    if let Some(sha) = sha {
        let _ = client
            .delete(&content_url)
            .bearer_auth(token)
            .json(&serde_json::json!({
                "message": "cleanup test artifact",
                "sha": sha,
                "branch": branch
            }))
            .send()
            .await;
    }
}

#[tokio::test]
async fn github_sync_round_trip_when_env_set() {
    let repo = match required_env("GITHUB_SYNC_TEST_REPO") {
        Some(v) => v,
        None => {
            eprintln!("Skipping GitHub sync test: missing GITHUB_SYNC_TEST_REPO");
            return;
        }
    };
    let token = match required_env("GITHUB_TOKEN") {
        Some(v) => v,
        None => {
            eprintln!("Skipping GitHub sync test: missing GITHUB_TOKEN");
            return;
        }
    };
    let branch = required_env("GITHUB_SYNC_TEST_BRANCH").unwrap_or_else(|| "main".to_string());
    let remote_path = format!("ci-sync/{}/state.sql", Uuid::new_v4());

    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("cc-switch.db");

    {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute("CREATE TABLE demo (id INTEGER PRIMARY KEY, val TEXT)", [])
            .unwrap();
        conn.execute("INSERT INTO demo (val) VALUES ('remote')", [])
            .unwrap();
    }

    let settings = SyncSettings {
        enabled: true,
        provider: SyncProviderKind::Github,
        mode: Some(SyncMode::Dump),
        github: Some(GithubSyncConfig {
            repo: Some(repo.clone()),
            branch: Some(branch.clone()),
            path: Some(remote_path.clone()),
            token: Some(token.clone()),
            token_env: None,
        }),
        ssh: None,
        http: None,
        local_path: Some(db_path.to_string_lossy().to_string()),
    };

    let manager = SyncManager::new(settings);
    manager.push_on_shutdown().await.unwrap();

    {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute("UPDATE demo SET val='local-change'", [])
            .unwrap();
    }

    manager.pull_startup().await.unwrap();

    let val: String = {
        let conn = Connection::open(&db_path).unwrap();
        conn.query_row("SELECT val FROM demo LIMIT 1", [], |row| row.get(0))
            .unwrap()
    };
    assert_eq!(val, "remote");

    cleanup_remote(&repo, &branch, &remote_path, &token).await;
}
