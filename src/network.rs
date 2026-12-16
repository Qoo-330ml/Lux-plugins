use std::{env, fmt, net::IpAddr};

use reqwest::{Client, ClientBuilder, Proxy, Url};

pub const PROXY_URL_ENV: &str = "LUX_PROXY_URL";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NetworkProxyError {
    InvalidUrl,
}

impl fmt::Display for NetworkProxyError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidUrl => formatter.write_str(
                "network proxy URL must use http, https, socks4, socks4a, socks5, or socks5h",
            ),
        }
    }
}

impl std::error::Error for NetworkProxyError {}

pub fn proxy_url_from_env() -> Result<Option<String>, NetworkProxyError> {
    match env::var(PROXY_URL_ENV) {
        Ok(value) if value.trim().is_empty() => Ok(None),
        Ok(value) => normalize_proxy_url(&value).map(Some),
        Err(_) => Ok(None),
    }
}

pub fn client_builder_from_env() -> Result<ClientBuilder, NetworkProxyError> {
    apply_proxy(Client::builder(), proxy_url_from_env()?.as_deref())
}

pub fn client_builder_from_env_or(
    proxy_url: Option<&str>,
) -> Result<ClientBuilder, NetworkProxyError> {
    match proxy_url {
        Some(proxy_url) => apply_proxy(Client::builder(), Some(proxy_url)),
        None => client_builder_from_env(),
    }
}

pub fn normalize_proxy_url(value: &str) -> Result<String, NetworkProxyError> {
    let value = value.trim();
    let url = Url::parse(value).map_err(|_| NetworkProxyError::InvalidUrl)?;
    if value.len() > 4096
        || !matches!(
            url.scheme(),
            "http" | "https" | "socks4" | "socks4a" | "socks5" | "socks5h"
        )
        || url.host_str().is_none()
    {
        return Err(NetworkProxyError::InvalidUrl);
    }
    Ok(value.to_owned())
}

pub fn redact_proxy_url(value: &str) -> Result<String, NetworkProxyError> {
    let value = normalize_proxy_url(value)?;
    let mut url = Url::parse(&value).map_err(|_| NetworkProxyError::InvalidUrl)?;
    url.set_username("")
        .map_err(|_| NetworkProxyError::InvalidUrl)?;
    url.set_password(None)
        .map_err(|_| NetworkProxyError::InvalidUrl)?;
    Ok(url.to_string())
}

pub fn proxy_url_has_credentials(value: &str) -> Result<bool, NetworkProxyError> {
    let value = normalize_proxy_url(value)?;
    let url = Url::parse(&value).map_err(|_| NetworkProxyError::InvalidUrl)?;
    Ok(!url.username().is_empty() || url.password().is_some())
}

pub fn apply_proxy(
    builder: ClientBuilder,
    proxy_url: Option<&str>,
) -> Result<ClientBuilder, NetworkProxyError> {
    let Some(proxy_url) = proxy_url.map(str::trim).filter(|value| !value.is_empty()) else {
        return Ok(builder);
    };
    let proxy_url = normalize_proxy_url(proxy_url)?;
    let proxy = Proxy::all(proxy_url)
        .map_err(|_| NetworkProxyError::InvalidUrl)?
        .no_proxy(reqwest::NoProxy::from_env());
    Ok(builder.no_proxy().proxy(proxy))
}

#[derive(Clone, Debug, Default)]
pub struct RemoteAccessPolicy {
    trusted_proxies: Vec<IpCidr>,
}

impl RemoteAccessPolicy {
    pub fn from_cidrs<I, S>(cidrs: I) -> Result<Self, String>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let trusted_proxies = cidrs
            .into_iter()
            .map(|value| IpCidr::parse(value.as_ref().trim()))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self { trusted_proxies })
    }

    pub fn from_env() -> Self {
        let value = std::env::var("LUX_TRUSTED_PROXY_CIDRS").unwrap_or_default();
        Self::from_cidrs(value.split(',').filter(|value| !value.trim().is_empty()))
            .unwrap_or_default()
    }

    pub fn is_remote(&self, peer: Option<&str>, forwarded_for: Option<&str>) -> bool {
        let Some(peer) = peer.and_then(|value| value.parse::<IpAddr>().ok()) else {
            return false;
        };
        let client = if self.is_trusted_ip(peer) {
            forwarded_for.and_then(first_forwarded_ip).unwrap_or(peer)
        } else {
            peer
        };
        is_public_address(client)
    }

    pub fn is_trusted_proxy(&self, peer: Option<&str>) -> bool {
        peer.and_then(|value| value.parse::<IpAddr>().ok())
            .is_some_and(|peer| self.is_trusted_ip(peer))
    }

    pub fn is_secure_request(&self, peer: Option<&str>, forwarded_proto: Option<&str>) -> bool {
        self.is_trusted_proxy(peer)
            && forwarded_proto
                .and_then(first_forwarded_proto)
                .is_some_and(|value| value.eq_ignore_ascii_case("https"))
    }

    fn is_trusted_ip(&self, peer: IpAddr) -> bool {
        self.trusted_proxies
            .iter()
            .any(|proxy| proxy.contains(peer))
    }
}

#[derive(Clone, Copy, Debug)]
struct IpCidr {
    network: IpAddr,
    prefix: u8,
}

impl IpCidr {
    fn parse(value: &str) -> Result<Self, String> {
        let (address, prefix) = value
            .split_once('/')
            .ok_or_else(|| format!("CIDR must contain '/': {value}"))?;
        let network = address
            .parse::<IpAddr>()
            .map_err(|_| format!("CIDR address is invalid: {value}"))?;
        let max_prefix = match network {
            IpAddr::V4(_) => 32,
            IpAddr::V6(_) => 128,
        };
        let prefix = prefix
            .parse::<u8>()
            .map_err(|_| format!("CIDR prefix is invalid: {value}"))?;
        if prefix > max_prefix {
            return Err(format!("CIDR prefix is out of range: {value}"));
        }
        Ok(Self { network, prefix })
    }

    fn contains(self, address: IpAddr) -> bool {
        match (self.network, address) {
            (IpAddr::V4(network), IpAddr::V4(address)) => {
                let network = u32::from(network);
                let address = u32::from(address);
                let mask = if self.prefix == 0 {
                    0
                } else {
                    u32::MAX << (32 - self.prefix)
                };
                network & mask == address & mask
            }
            (IpAddr::V6(network), IpAddr::V6(address)) => {
                let network = u128::from(network);
                let address = u128::from(address);
                let mask = if self.prefix == 0 {
                    0
                } else {
                    u128::MAX << (128 - self.prefix)
                };
                network & mask == address & mask
            }
            _ => false,
        }
    }
}

fn first_forwarded_ip(value: &str) -> Option<IpAddr> {
    value
        .split(',')
        .next()
        .map(str::trim)
        .and_then(|value| value.parse::<IpAddr>().ok())
}

fn first_forwarded_proto(value: &str) -> Option<&str> {
    value
        .split(',')
        .next()
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

fn ipv4_compatible_target(address: std::net::Ipv6Addr) -> Option<std::net::Ipv4Addr> {
    if address.is_unspecified() || address.is_loopback() {
        return None;
    }
    let segments = address.segments();
    if segments[0..6].iter().any(|segment| *segment != 0) {
        return None;
    }
    let [high, low] = [segments[6], segments[7]];
    Some(std::net::Ipv4Addr::new(
        (high >> 8) as u8,
        (high & 0xff) as u8,
        (low >> 8) as u8,
        (low & 0xff) as u8,
    ))
}

fn canonical_ip(address: IpAddr) -> IpAddr {
    match address {
        IpAddr::V4(_) => address,
        IpAddr::V6(v6) => v6
            .to_ipv4_mapped()
            .or_else(|| ipv4_compatible_target(v6))
            .map_or(address, IpAddr::V4),
    }
}

pub fn is_public_address(address: IpAddr) -> bool {
    match canonical_ip(address) {
        IpAddr::V4(address) => {
            let octets = address.octets();
            !(address.is_private()
                || address.is_loopback()
                || address.is_link_local()
                || address.is_unspecified()
                || address.is_multicast()
                || octets[0] == 0
                || (octets[0] == 100 && (octets[1] & 0b1100_0000) == 0b0100_0000)
                || matches!(
                    (octets[0], octets[1], octets[2]),
                    (192, 0, 0)
                        | (192, 0, 2)
                        | (192, 88, 99)
                        | (198, 18 | 19, _)
                        | (198, 51, 100)
                        | (203, 0, 113)
                )
                || octets[0] >= 240)
        }
        IpAddr::V6(address) => {
            let segments = address.segments();
            let is_tunnel = segments[0] == 0x2002
                || (segments[0] == 0x2001 && segments[1] == 0)
                || (segments[0] == 0x0064 && segments[1] == 0xff9b);
            let is_documentation = segments[0] == 0x2001 && segments[1] == 0x0db8;
            let is_discard =
                segments[0] == 0x0100 && segments[1] == 0 && segments[2] == 0 && segments[3] == 0;
            !(address.is_loopback()
                || address.is_unspecified()
                || address.is_multicast()
                || address.is_unique_local()
                || address.is_unicast_link_local()
                || is_tunnel
                || is_documentation
                || is_discard)
        }
    }
}

#[cfg(test)]
mod tests {
    use reqwest::Client;

    use super::{NetworkProxyError, apply_proxy, redact_proxy_url};

    #[test]
    fn proxy_status_redacts_credentials() {
        let redacted = redact_proxy_url("http://proxy-user@127.0.0.1:7890")
            .expect("proxy URL should be valid");

        assert_eq!(redacted, "http://127.0.0.1:7890/");
        assert!(!redacted.contains("proxy-user"));
    }

    #[test]
    fn proxy_configuration_accepts_supported_schemes_and_proxy_credentials() {
        for proxy_url in [
            "http://192.168.1.2:7890",
            "https://192.168.1.2:8443",
            "socks4://127.0.0.1:1080",
            "socks4a://127.0.0.1:1080",
            "socks5://127.0.0.1:1080",
            "socks5h://127.0.0.1:1080",
        ] {
            let result = apply_proxy(Client::builder(), Some(proxy_url)).and_then(|builder| {
                builder
                    .build()
                    .map(|_| ())
                    .map_err(|_| NetworkProxyError::InvalidUrl)
            });
            assert!(result.is_ok(), "proxy URL should be supported: {proxy_url}");
        }

        assert!(apply_proxy(Client::builder(), Some("http://proxy-user:@127.0.0.1:8080")).is_ok());
        assert!(matches!(
            apply_proxy(Client::builder(), Some("ftp://proxy.invalid:7890")),
            Err(NetworkProxyError::InvalidUrl)
        ));
    }

    #[test]
    fn empty_proxy_configuration_is_disabled() {
        assert!(apply_proxy(Client::builder(), Some("  ")).is_ok());
        assert!(apply_proxy(Client::builder(), None).is_ok());
    }

    #[test]
    fn public_address_filter_rejects_multicast_and_reserved_ipv4() {
        assert!(!super::is_public_address(
            "224.0.0.1".parse().expect("multicast IP")
        ));
        assert!(!super::is_public_address(
            "240.0.0.1".parse().expect("reserved IP")
        ));
        assert!(!super::is_public_address(
            "255.255.255.255".parse().expect("broadcast IP")
        ));
        assert!(!super::is_public_address(
            "192.0.0.1".parse().expect("IETF protocol IP")
        ));
        assert!(!super::is_public_address(
            "192.0.2.1".parse().expect("TEST-NET-1 IP")
        ));
        assert!(super::is_public_address(
            "192.0.1.5".parse().expect("ordinary public IP")
        ));
    }

    #[test]
    fn public_address_filter_rejects_private_link_local_multicast_and_embedded_ipv4_in_ipv6() {
        for blocked in [
            "::",
            "::1",
            "fe80::1",
            "ff02::1",
            "fc00::1",
            "fd12:3456:789a::1",
            "::ffff:127.0.0.1",
            "::ffff:169.254.169.254",
            "::ffff:10.0.0.1",
            "::127.0.0.1",
            "2002:7f00:0001::",
            "2001::1",
            "64:ff9b::127.0.0.1",
            "2001:db8::1",
            "100::1",
        ] {
            assert!(
                !super::is_public_address(blocked.parse().expect("IPv6")),
                "{blocked} must not be treated as public"
            );
        }
        for allowed in ["2606:2800:220:1:248:1893:25c8:1946", "::ffff:93.184.216.34"] {
            assert!(
                super::is_public_address(allowed.parse().expect("public IPv6")),
                "{allowed} should be treated as public"
            );
        }
    }
}
