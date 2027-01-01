//! Key files: `~/.config/freenet/website-keys/<name>.toml`, or any path.
//!
//! `[web_container]` holds the keys of the shared web container. `[keys]` holds
//! the Ed25519 key of a website from before it. A website that moved has both.

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::Context;
use ed25519_dalek::SigningKey;

use crate::web_container::SiteKeys;

const TABLE: &str = "web_container";
/// Ends the name of the file that `change-keys` moves the first keys to.
const FIRST_KEYS_SUFFIX: &str = ".first-keys";

pub(super) struct KeyFile {
    pub path: PathBuf,
    table: toml::Table,
}

pub(super) fn keys_dir() -> anyhow::Result<PathBuf> {
    let config_dir = dirs::config_dir().context("Could not determine config directory")?;
    Ok(config_dir.join("freenet").join("website-keys"))
}

/// The file of the key called `name`, or `name` itself if it is a path (it has a
/// `/`) and no key has that name.
fn resolve(name: &str) -> anyhow::Result<PathBuf> {
    let named = keys_dir()?.join(format!("{name}.toml"));
    let is_path = name.contains(std::path::is_separator);
    Ok(if is_path && !named.exists() {
        PathBuf::from(name)
    } else {
        named
    })
}

impl KeyFile {
    pub fn load(name: &str) -> anyhow::Result<Self> {
        let path = resolve(name)?;
        if !path.exists() {
            anyhow::bail!(
                "No key named '{name}' ({} does not exist). Run `fdev website init {name}` first.",
                path.display()
            );
        }
        Self::read(path)
    }

    pub fn read(path: PathBuf) -> anyhow::Result<Self> {
        let text = fs::read_to_string(&path)
            .with_context(|| format!("Failed to read key file {}", path.display()))?;
        // The parser's own message quotes the line, which may hold a secret.
        let table = toml::from_str(&text)
            .map_err(|_| anyhow::anyhow!("{} is not valid TOML", path.display()))?;
        Ok(Self { path, table })
    }

    pub fn create(name: &str, keys: &SiteKeys) -> anyhow::Result<Self> {
        let path = resolve(name)?;
        if path.exists() {
            anyhow::bail!(
                "Key '{name}' already exists at {}. \
                 Remove it first if you want to generate a new keypair. \
                 WARNING: Losing your signing key means you can never update your website.",
                path.display()
            );
        }
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut file = Self {
            path,
            table: toml::Table::new(),
        };
        file.set_site_keys(keys)?;
        write_new(&file.path, &file.text()?)?;
        Ok(file)
    }

    /// All names in the keys directory, sorted.
    pub fn names() -> anyhow::Result<Vec<String>> {
        let dir = keys_dir()?;
        if !dir.exists() {
            return Ok(Vec::new());
        }
        let mut names = Vec::new();
        for entry in fs::read_dir(&dir)? {
            let path = entry?.path();
            if path.extension().and_then(|e| e.to_str()) == Some("toml") {
                let name = path.file_stem().unwrap_or_default().to_string_lossy();
                if !name.ends_with(FIRST_KEYS_SUFFIX) {
                    names.push(name.into_owned());
                }
            }
        }
        names.sort();
        Ok(names)
    }

    /// The Ed25519 key of the website's address from before the shared web
    /// container: 64 hex digits, or as other apps' tools write it, in base58 with
    /// or without River's `river:v1:sk:`.
    pub fn old_key(&self) -> anyhow::Result<Option<SigningKey>> {
        let Some(keys) = self.table.get("keys") else {
            return Ok(None);
        };
        let text = keys
            .get("signing_key")
            .and_then(|v| v.as_str())
            .context("Missing keys.signing_key in config")?;
        let base58 = text.strip_prefix("river:v1:sk:").unwrap_or(text);
        let bytes = hex::decode(text)
            .ok()
            .or_else(|| bs58::decode(base58).into_vec().ok());
        let bytes: [u8; 32] = bytes
            .and_then(|b| b.try_into().ok())
            .context("keys.signing_key is not a 32-byte key")?;
        Ok(Some(SigningKey::from_bytes(&bytes)))
    }

    pub fn site_keys(&self) -> anyhow::Result<Option<SiteKeys>> {
        let Some(table) = self.table.get(TABLE) else {
            return Ok(None);
        };
        let keys = table
            .clone()
            .try_into()
            .map_err(|e: toml::de::Error| anyhow::anyhow!("{}", e.message()))
            .with_context(|| format!("Bad [{TABLE}] in {}", self.path.display()))?;
        Ok(Some(keys))
    }

    fn set_site_keys(&mut self, keys: &SiteKeys) -> anyhow::Result<()> {
        self.table
            .insert(TABLE.into(), toml::Value::try_from(keys)?);
        Ok(())
    }

    fn text(&self) -> anyhow::Result<String> {
        Ok(format!(
            "# Freenet website keys. Keep this file secret, and keep a backup.\n\n{}",
            toml::to_string(&self.table)?
        ))
    }

    /// Replace the site keys in the file. All else but comments stays.
    pub fn save_site_keys(&mut self, keys: &SiteKeys) -> anyhow::Result<()> {
        self.set_site_keys(keys)?;
        // Through a symlink, so that the link stays.
        let path = fs::canonicalize(&self.path)?;
        let mut new = path.clone().into_os_string();
        new.push(".new");
        let new = PathBuf::from(new);
        if new.exists() {
            fs::remove_file(&new)?;
        }
        write_new(&new, &self.text()?)?;
        fs::rename(&new, &path)?;
        Ok(())
    }

    /// Where `change-keys` puts the first keys.
    pub fn first_keys_path(&self) -> PathBuf {
        let stem = self.path.file_stem().unwrap_or_default().to_string_lossy();
        self.path
            .with_file_name(format!("{stem}{FIRST_KEYS_SUFFIX}.toml"))
    }

    /// Copy this file to [`Self::first_keys_path`], where a copy may already be.
    pub fn copy_first_keys(&self) -> anyhow::Result<PathBuf> {
        let path = self.first_keys_path();
        if path.exists() {
            if Self::read(path.clone())?.table.get(TABLE) != self.table.get(TABLE) {
                anyhow::bail!(
                    "{} already exists and holds other keys. Move it away first.",
                    path.display()
                );
            }
        } else {
            write_new(&path, &self.text()?)?;
        }
        Ok(path)
    }
}

/// Write a file that must not exist yet, readable by its owner only.
fn write_new(path: &Path, text: &str) -> anyhow::Result<()> {
    let mut options = fs::File::options();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options
        .open(path)
        .with_context(|| format!("Failed to create {}", path.display()))?;
    file.write_all(text.as_bytes())?;
    file.sync_all()?;
    Ok(())
}
