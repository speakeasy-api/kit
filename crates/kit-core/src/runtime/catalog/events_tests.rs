#![cfg(any(target_os = "macos", target_os = "linux", windows))]
#![allow(clippy::disallowed_methods, clippy::unwrap_used, clippy::expect_used)]

use std::fs;
use std::path::Path;
use std::time::Duration;

use tokio::sync::watch;

use super::{Inventory, Runtime};

const POLL_INTERVAL: Duration = Duration::from_secs(3600);

fn write_skill(path: &Path, description: &str) {
    fs::write(
        path,
        format!("---\nname: event-skill\ndescription: {description}\n---\nhello\n"),
    )
    .unwrap();
}

async fn wait_for_skill(live: &mut watch::Receiver<Inventory>, expected: Option<&str>) {
    let published = live.wait_for(|inventory| {
        inventory.as_ref().is_some_and(|skills| {
            skills
                .iter()
                .find(|skill| skill.name == "event-skill")
                .map(|skill| skill.description.as_str())
                == expected
        })
    });
    drop(
        tokio::time::timeout(Duration::from_secs(15), published)
            .await
            .expect("catalog did not publish the filesystem change")
            .unwrap(),
    );
}

#[tokio::test]
async fn missing_skills_root_then_atomic_replacement_and_deletion() {
    let root = tempfile::tempdir().unwrap();
    let runtime = Runtime::new(root.path(), "test-model").unwrap();
    let runtime = Runtime::with_skill_poll_interval(runtime, POLL_INTERVAL).unwrap();
    let mut live = runtime.subscribe_catalog().await;
    wait_for_skill(&mut live, None).await;

    let dir = root.path().join(".agents/skills/event-skill");
    fs::create_dir_all(&dir).unwrap();
    let skill = dir.join("SKILL.md");
    write_skill(&skill, "First");
    wait_for_skill(&mut live, Some("First")).await;

    let replacement = dir.join("SKILL.tmp");
    write_skill(&replacement, "Replacement");
    fs::rename(replacement, &skill).unwrap();
    wait_for_skill(&mut live, Some("Replacement")).await;

    fs::remove_file(skill).unwrap();
    wait_for_skill(&mut live, None).await;
}

#[tokio::test]
async fn config_insertion_then_external_path_plugin_edit_on_same_subscription() {
    let root = tempfile::tempdir().unwrap();
    let package = tempfile::tempdir().unwrap();
    let dir = package.path().join("skills/event-skill");
    fs::create_dir_all(&dir).unwrap();
    fs::write(
        package.path().join("plugin.json"),
        r#"{"$schema":"https://agent-plugins.org/schemas/1.0.0/plugin.schema.json","name":"live-plugin"}"#,
    )
    .unwrap();
    let skill = dir.join("SKILL.md");
    write_skill(&skill, "Original");

    let path = root.path();
    let config = path.join("config.toml");
    fs::write(&config, "").unwrap();
    let plugins = crate::plugins::PluginRuntime::load(
        config.clone(),
        path.into(),
        path.join("cache"),
        path.join("data"),
    )
    .await
    .unwrap();
    let runtime = Runtime::new(path, "test-model").unwrap();
    let runtime = Runtime::with_plugin_runtime(runtime, Some(plugins)).unwrap();
    let runtime = Runtime::with_mcp_config(
        runtime,
        None,
        Vec::new(),
        false,
        crate::tools::mcp::CredentialStorage::Memory,
    )
    .await
    .unwrap();
    let runtime = Runtime::with_skill_poll_interval(runtime, POLL_INTERVAL).unwrap();
    let mut live = runtime.subscribe_catalog().await;
    wait_for_skill(&mut live, None).await;

    fs::write(
        config,
        format!(
            "[plugins.live]\nsource = 'path'\npath = '{}'\n",
            package.path().display()
        ),
    )
    .unwrap();
    wait_for_skill(&mut live, Some("Original")).await;
    // The first edit can race the initial scan after the plugin watch is armed.
    for description in ["Edited", "Edited again"] {
        write_skill(&skill, description);
        wait_for_skill(&mut live, Some(description)).await;
    }
}

#[cfg(unix)]
#[tokio::test]
async fn retargeted_agents_root_observes_edits_in_new_location() {
    use std::os::unix::fs::symlink;
    let root = tempfile::tempdir().unwrap();
    let first = tempfile::tempdir().unwrap();
    let second = tempfile::tempdir().unwrap();
    for (dir, description) in [(first.path(), "First"), (second.path(), "Second")] {
        let skill = dir.join("skills/event-skill");
        fs::create_dir_all(&skill).unwrap();
        write_skill(&skill.join("SKILL.md"), description);
    }
    let link = root.path().join(".agents");
    symlink(first.path(), &link).unwrap();
    let runtime = Runtime::with_skill_poll_interval(
        Runtime::new(root.path(), "test-model").unwrap(),
        POLL_INTERVAL,
    )
    .unwrap();
    let mut live = runtime.subscribe_catalog().await;
    wait_for_skill(&mut live, Some("First")).await;
    let tmp = root.path().join("new-link");
    symlink(second.path(), &tmp).unwrap();
    fs::rename(tmp, &link).unwrap();
    wait_for_skill(&mut live, Some("Second")).await;
    write_skill(
        &second.path().join("skills/event-skill/SKILL.md"),
        "Updated",
    );
    wait_for_skill(&mut live, Some("Updated")).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn moved_out_and_back_restores_descendant_watches() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join(".agents/skills/event-skill");
    fs::create_dir_all(&dir).unwrap();
    let skill = dir.join("SKILL.md");
    write_skill(&skill, "Original");
    let runtime = Runtime::with_skill_poll_interval(
        Runtime::new(root.path(), "test-model").unwrap(),
        POLL_INTERVAL,
    )
    .unwrap();
    let mut live = runtime.subscribe_catalog().await;
    wait_for_skill(&mut live, Some("Original")).await;
    let other = root.path().join("moved");
    fs::rename(&dir, &other).unwrap();
    write_skill(&other.join("SKILL.md"), "Moved");
    fs::rename(&other, &dir).unwrap();
    wait_for_skill(&mut live, Some("Moved")).await;
    write_skill(&skill, "After return");
    wait_for_skill(&mut live, Some("After return")).await;
}
