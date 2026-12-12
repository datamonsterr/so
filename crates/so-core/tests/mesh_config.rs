#![allow(clippy::unwrap_used)]

use std::path::Path;

use so_core::Config;

#[test]
fn mesh_config_accepts_spec_example() {
    let spec = include_str!("../../../SPEC.md");
    let (_, example) = spec.split_once("\n  [machine]\n").unwrap();
    let (example, _) = example.split_once("\n  ```").unwrap();
    let config = Config::parse(&format!("[machine]\n{example}"), Path::new("config.toml")).unwrap();
    assert_eq!(
        config.get_value("machine.name").unwrap(),
        Some(toml::Value::String("gpu-box".into()))
    );
    assert_eq!(
        config.get_value("mesh.enabled").unwrap(),
        Some(toml::Value::Boolean(false))
    );
}
