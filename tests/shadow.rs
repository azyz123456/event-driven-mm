use std::process::Command;

#[test]
fn shadow_requires_explicit_valid_fees_before_creating_a_journal() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let log = dir.path().join("should-not-exist.jsonl");
    let config = dir.path().join("fees.json");
    for fees in [
        None,
        Some("{}"),
        Some(
            r#"{"fees_bps":{"hyperliquid_maker":"0","hyperliquid_taker":"101","lighter_maker":"0","lighter_taker":"0"}}"#,
        ),
    ] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_event-driven-mm"));
        command
            .args([
                "maker",
                "--config",
                "examples/maker-testnet.json",
                "--shadow",
                "--duration-secs",
                "1",
                "--log",
            ])
            .arg(&log);
        if let Some(fees) = fees {
            std::fs::write(&config, fees)?;
            command.arg("--shadow-config").arg(&config);
        }
        let output = command.output()?;
        assert!(!output.status.success());
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            error.contains("--shadow-config")
                || error.contains("missing field")
                || error.contains("taker fee override"),
            "{error}"
        );
        assert!(!log.exists());
    }
    Ok(())
}

#[test]
fn shadow_rejects_account_arguments_and_observe_before_creating_a_journal() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let log = dir.path().join("should-not-exist.jsonl");
    for extra in [
        vec!["--observe"],
        vec![
            "--hyperliquid-account",
            "0x0000000000000000000000000000000000000000",
        ],
        vec!["--lighter-account", "1"],
        vec!["--lighter-account", "1", "--lighter-key-index", "1"],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_event-driven-mm"))
            .args([
                "maker",
                "--config",
                "examples/maker-testnet.json",
                "--shadow",
                "--shadow-config",
                "examples/shadow.json",
                "--duration-secs",
                "1",
                "--log",
            ])
            .arg(&log)
            .args(extra)
            .output()?;
        assert!(!output.status.success());
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains("cannot be used with"), "{error}");
        assert!(!log.exists());
    }
    Ok(())
}
