use std::fmt::{self, Display, Formatter};
use std::net::{Ipv4Addr, Ipv6Addr};

use axum::http::uri::Authority;
use serde::de::Error as _;
use serde::{Deserialize, Deserializer};
use url::Host;

#[derive(Debug, Clone, Deserialize)]
#[serde(try_from = "String")]
pub struct AllowedHost {
    host: String,
    port: Option<u16>,
}

impl AllowedHost {
    pub(super) fn loopback() -> Vec<Self> {
        ["localhost", "127.0.0.1", "[::1]"]
            .map(|host| Self {
                host: host.to_owned(),
                port: None,
            })
            .into()
    }

    pub fn allows(&self, authority: &Authority) -> bool {
        authority.host().eq_ignore_ascii_case(&self.host)
            && self
                .port
                .is_none_or(|port| authority.port_u16() == Some(port))
    }
}

impl TryFrom<String> for AllowedHost {
    type Error = String;

    fn try_from(entry: String) -> Result<Self, String> {
        if let Ok(address) = entry.parse::<Ipv6Addr>() {
            return Ok(Self {
                host: format!("[{address}]"),
                port: None,
            });
        }
        if entry.contains(['/', '@']) {
            return Err(format!(
                "'{entry}' must be a host and an optional port, with no scheme, path or user"
            ));
        }
        if entry.contains('*') {
            return Err(format!(
                "'{entry}' has a wildcard, but each host must be listed in full"
            ));
        }
        let (host, port) = match entry.rsplit_once(':') {
            Some((host, port)) if !entry.ends_with(']') => (host, Some(port)),
            _ => (entry.as_str(), None),
        };
        if host.contains(':') && !host.starts_with('[') {
            return Err(format!(
                "'{entry}' needs brackets around its IPv6 address, like [::1]:8080"
            ));
        }
        let port = port
            .map(str::parse)
            .transpose()
            .map_err(|_| format!("'{entry}' has an invalid port"))?;
        let parsed = Host::parse(host).map_err(|error| format!("'{entry}': {error}"))?;
        // URL parsing reads 10.1 as 10.0.0.1, so a dropped octet would
        // silently name another address.
        if matches!(parsed, Host::Ipv4(_)) && host.parse::<Ipv4Addr>().is_err() {
            return Err(format!(
                "'{entry}' must write its IPv4 address as four decimal numbers"
            ));
        }
        Ok(Self {
            host: parsed.to_string(),
            port,
        })
    }
}

impl Display for AllowedHost {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self.port {
            Some(port) => write!(formatter, "{}:{port}", self.host),
            None => formatter.write_str(&self.host),
        }
    }
}

pub(super) fn at_least_one<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<AllowedHost>, D::Error> {
    let hosts = Vec::deserialize(deserializer)?;
    if hosts.is_empty() {
        return Err(D::Error::custom("must name at least one host"));
    }
    Ok(hosts)
}

#[cfg(test)]
mod tests;
