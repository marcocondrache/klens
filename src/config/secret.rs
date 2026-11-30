use std::path::PathBuf;

use secrecy::{ExposeSecret, SecretString};
use serde::Deserialize;

/// A credential, read from where the config says it is: `{value: TEXT}`,
/// `{env: NAME}`, or `{file: PATH}`. A file's trailing newlines are dropped.
#[derive(Debug, Clone, Deserialize)]
#[serde(try_from = "Source")]
pub struct Secret(SecretString);

/// Untagged so that a bare string, most likely the secret itself, fails with
/// the `expecting` text instead of being quoted back as an unknown variant.
#[derive(Deserialize)]
#[serde(
    untagged,
    deny_unknown_fields,
    expecting = "a secret source: {value: TEXT}, {env: NAME} or {file: PATH}"
)]
enum Source {
    Value { value: String },
    Env { env: String },
    File { file: PathBuf },
}

impl TryFrom<Source> for Secret {
    type Error = String;

    fn try_from(source: Source) -> Result<Self, String> {
        let text = match source {
            Source::Value { value } => value,
            Source::Env { env } => {
                std::env::var(&env).map_err(|error| format!("{env}: {error}"))?
            }
            Source::File { file } => std::fs::read_to_string(&file)
                .map_err(|error| format!("{}: {error}", file.display()))?
                .trim_end_matches(['\r', '\n'])
                .to_owned(),
        };
        Ok(Self(text.into()))
    }
}

impl ExposeSecret<str> for Secret {
    fn expose_secret(&self) -> &str {
        self.0.expose_secret()
    }
}

/// A [`Secret`] that keys an HMAC or stands as a gateway's shared secret,
/// used exactly as written.
#[derive(Debug, Clone, Deserialize)]
#[serde(try_from = "Secret")]
pub struct KeyMaterial(Secret);

impl KeyMaterial {
    pub const MIN_BYTES: usize = 32;

    pub fn as_bytes(&self) -> &[u8] {
        self.0.expose_secret().as_bytes()
    }
}

impl TryFrom<Secret> for KeyMaterial {
    type Error = String;

    fn try_from(secret: Secret) -> Result<Self, String> {
        if secret.expose_secret().len() < Self::MIN_BYTES {
            return Err(format!("must be at least {} bytes", Self::MIN_BYTES));
        }
        Ok(Self(secret))
    }
}

#[cfg(test)]
mod tests;
