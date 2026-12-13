use std::collections::BTreeSet;
use std::fs;
use std::io;

use so_core::fsutil::write_atomic;
use so_core::proto::RpcError;

use super::super::mesh_log::{Field, View};
use super::super::unavailable;
use super::{Member, Members};

impl Members {
    pub(super) fn check_projection_slot(&self, name: &str) -> Result<(), RpcError> {
        let target = self.dir.join(name).with_extension("toml");
        match fs::symlink_metadata(target) {
            Ok(meta) if meta.is_file() => Ok(()),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
            _ => Err(unavailable("mesh_log_storage_failure")),
        }
    }

    pub(super) fn refresh_projection(&self, view: &View) {
        if self.write_projection(view).is_err() {
            tracing::warn!("could not regenerate Machine files from Mesh history");
        }
    }

    fn write_projection(&self, view: &View) -> Result<(), RpcError> {
        let local = self.key.public();
        let mut files = BTreeSet::new();
        if view.members.contains_key(&local) {
            for (id, machine) in &view.members {
                if *id != local {
                    self.check_projection_slot(&machine.name)?;
                    files.insert(machine.name.as_str());
                }
            }
            for (id, machine) in &view.members {
                if *id != local {
                    self.write_member(
                        &Member {
                            name: machine.name.clone(),
                            address: machine.address.clone(),
                            version: machine.version.clone(),
                            dial: true,
                            accepted_invite: None,
                        },
                        view.fields
                            .range((*id, "")..=(*id, "z"))
                            .map(|(_, field)| field),
                    )?;
                }
            }
        }
        let dir = fs::read_dir(&self.dir).map_err(|_| unavailable("mesh_log_storage_failure"))?;
        for item in dir {
            let Ok(item) = item else { continue };
            let path = item.path();
            if path.extension().and_then(|ext| ext.to_str()) == Some("toml")
                && path
                    .file_stem()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| !files.contains(name))
                && item.file_type().is_ok_and(|kind| kind.is_file())
            {
                fs::remove_file(path).map_err(|_| unavailable("mesh_log_storage_failure"))?;
            }
        }
        Ok(())
    }

    fn write_member<'a>(
        &self,
        member: &Member,
        fields: impl Iterator<Item = &'a Field>,
    ) -> Result<(), RpcError> {
        let file = self.dir.join(&member.name).with_extension("toml");
        let mut data = toml::Table::try_from(member)
            .map_err(|_| unavailable("could not encode Machine membership"))?;
        for field in fields {
            let value = match field {
                Field::Cap(value) => toml::Value::Integer((*value).into()),
                Field::Priority(value) => toml::Value::Integer((*value).into()),
                Field::Enabled(value) => toml::Value::Boolean(*value),
                Field::Description(value) => toml::Value::String(value.clone()),
                Field::Name(_) => continue,
            };
            data.insert(field.name().to_owned(), value);
        }
        let data = toml::to_string(&data)
            .map_err(|_| unavailable("could not encode Machine membership"))?;
        write_atomic(&file, data.as_bytes())
            .map_err(|_| unavailable("could not persist Machine membership"))
    }
}
