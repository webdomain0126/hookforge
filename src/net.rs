//! SSRF protection: HookForge may only deliver to public internet addresses.
//!
//! Three layers:
//! 1. `check_url` when an endpoint is registered (and again before each send):
//!    must be https, have a host, no user:password, and an IP host must be public.
//! 2. `PublicOnlyResolver` when connecting: a hostname is looked up right then,
//!    and private addresses are dropped. This also stops DNS rebinding, where a
//!    name points somewhere public at registration and somewhere private later.
//! 3. `http_client` never follows redirects, so a public URL cannot bounce the
//!    request to a private one. A 3xx counts as a failed attempt. It also ignores
//!    proxy settings, because a proxy would do the address lookup instead of us.

use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;

use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::redirect::Policy;
use reqwest::Url;

/// Why a URL is not allowed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UrlProblem {
    Invalid,
    NotHttps,
    NoHost,
    HasCredentials,
    PrivateAddress,
}

/// Checks a receiver URL without any network calls.
pub fn check_url(raw: &str) -> Result<Url, UrlProblem> {
    let url = Url::parse(raw).map_err(|_| UrlProblem::Invalid)?;

    if url.scheme() != "https" {
        return Err(UrlProblem::NotHttps);
    }

    let host = match url.host_str() {
        Some(h) if !h.is_empty() => h,
        _ => return Err(UrlProblem::NoHost),
    };

    if !url.username().is_empty() || url.password().is_some() {
        return Err(UrlProblem::HasCredentials);
    }

    // IPv6 hosts come with brackets: [::1]
    let bare = host.trim_start_matches('[').trim_end_matches(']');

    if let Ok(ip) = bare.parse::<IpAddr>() {
        // An IP address skips DNS, so it must be checked here.
        if !is_public_ip(ip) {
            return Err(UrlProblem::PrivateAddress);
        }
    } else {
        // Obvious local names get a clear error now; everything else is
        // checked by the resolver at connect time.
        let lower = bare.to_ascii_lowercase();
        if lower == "localhost" || lower.ends_with(".localhost") {
            return Err(UrlProblem::PrivateAddress);
        }
    }

    Ok(url)
}

/// True only for addresses on the public internet.
pub fn is_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_public_v4(v4),
        IpAddr::V6(v6) => is_public_v6(v6),
    }
}

fn is_public_v4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();
    let blocked = a == 0                                  // 0.0.0.0/8 "this network"
        || a == 10                                        // 10.0.0.0/8 private
        || (a == 100 && (64..=127).contains(&b))          // 100.64.0.0/10 carrier NAT
        || a == 127                                       // 127.0.0.0/8 loopback
        || (a == 169 && b == 254)                         // 169.254.0.0/16 link-local, cloud metadata
        || (a == 172 && (16..=31).contains(&b))           // 172.16.0.0/12 private
        || (a == 192 && b == 0 && c == 0)                 // 192.0.0.0/24 protocol assignments
        || (a == 192 && b == 0 && c == 2)                 // 192.0.2.0/24 documentation
        || (a == 192 && b == 168)                         // 192.168.0.0/16 private
        || (a == 198 && (18..=19).contains(&b))           // 198.18.0.0/15 benchmarking
        || (a == 198 && b == 51 && c == 100)              // 198.51.100.0/24 documentation
        || (a == 203 && b == 0 && c == 113)               // 203.0.113.0/24 documentation
        || a >= 224;                                      // multicast, reserved, broadcast
    !blocked
}

fn is_public_v6(ip: Ipv6Addr) -> bool {
    // An IPv4 address hidden inside IPv6 (::ffff:10.0.0.1) is judged as IPv4.
    if let Some(v4) = ip.to_ipv4_mapped() {
        return is_public_v4(v4);
    }

    let s = ip.segments();

    // NAT64 (64:ff9b::/96) also wraps an IPv4 address.
    if s[0] == 0x64 && s[1] == 0xff9b && s[2..6] == [0, 0, 0, 0] {
        let v4 = Ipv4Addr::new((s[6] >> 8) as u8, s[6] as u8, (s[7] >> 8) as u8, s[7] as u8);
        return is_public_v4(v4);
    }

    let blocked = ip.is_unspecified()                     // ::
        || ip.is_loopback()                               // ::1
        || ip.is_multicast()                              // ff00::/8
        || (s[0] & 0xfe00) == 0xfc00                      // fc00::/7 unique local (private)
        || (s[0] & 0xffc0) == 0xfe80                      // fe80::/10 link-local
        || (s[0] == 0x2001 && s[1] == 0x0db8);            // 2001:db8::/32 documentation
    !blocked
}

/// The error returned when a hostname only leads to private addresses.
#[derive(Debug)]
struct BlockedHost(String);

impl fmt::Display for BlockedHost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "blocked: {} does not resolve to a public address", self.0)
    }
}

impl std::error::Error for BlockedHost {}

/// Looks up hostnames at connect time and keeps only public addresses.
pub struct PublicOnlyResolver;

impl Resolve for PublicOnlyResolver {
    fn resolve(&self, name: Name) -> Resolving {
        Box::pin(async move {
            let host = name.as_str().to_string();
            let found = tokio::net::lookup_host((host.as_str(), 0)).await?;
            let public: Vec<SocketAddr> = found.filter(|a| is_public_ip(a.ip())).collect();

            if public.is_empty() {
                return Err(Box::new(BlockedHost(host)) as Box<dyn std::error::Error + Send + Sync>);
            }

            let addrs: Addrs = Box::new(public.into_iter());
            Ok(addrs)
        })
    }
}

/// The HTTP client every worker uses: public addresses only, no redirects.
pub fn http_client(timeout: Duration) -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(timeout)
        .redirect(Policy::none())
        // Connect directly. With a proxy, the proxy would look up the address
        // instead of us, and the private-address check would be skipped.
        .no_proxy()
        .dns_resolver(PublicOnlyResolver)
        .build()
        .expect("could not build HTTP client")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    #[test]
    fn public_addresses_are_allowed() {
        for s in ["8.8.8.8", "1.1.1.1", "93.184.216.34", "2606:4700:4700::1111"] {
            assert!(is_public_ip(ip(s)), "{s} should be public");
        }
    }

    #[test]
    fn private_and_special_addresses_are_blocked() {
        for s in [
            "127.0.0.1", "10.1.2.3", "172.16.0.1", "172.31.255.255", "192.168.1.10",
            "169.254.169.254", "100.64.0.1", "0.0.0.0", "224.0.0.1", "255.255.255.255",
            "::1", "::", "fc00::1", "fd12::1", "fe80::1", "ff02::1",
            "::ffff:127.0.0.1", "::ffff:169.254.169.254", "64:ff9b::a9fe:a9fe",
        ] {
            assert!(!is_public_ip(ip(s)), "{s} should be blocked");
        }
    }

    #[test]
    fn edges_of_private_ranges_are_public() {
        for s in ["172.15.255.255", "172.32.0.0", "100.63.255.255", "100.128.0.0", "11.0.0.1"] {
            assert!(is_public_ip(ip(s)), "{s} should be public");
        }
    }

    #[test]
    fn good_url_passes() {
        assert!(check_url("https://example.com/hook").is_ok());
        assert!(check_url("https://8.8.8.8/hook").is_ok());
    }

    #[test]
    fn bad_urls_are_rejected() {
        assert_eq!(check_url("not a url").unwrap_err(), UrlProblem::Invalid);
        assert_eq!(check_url("https://").unwrap_err(), UrlProblem::Invalid);
        assert_eq!(check_url("http://example.com").unwrap_err(), UrlProblem::NotHttps);
        assert_eq!(check_url("https://user:pw@example.com").unwrap_err(), UrlProblem::HasCredentials);
    }

    #[test]
    fn private_hosts_in_urls_are_rejected() {
        for u in [
            "https://localhost:5432",
            "https://api.localhost/x",
            "https://127.0.0.1/hook",
            "https://169.254.169.254/latest/meta-data/",
            "https://[::1]/hook",
            "https://[::ffff:10.0.0.1]/hook",
            "https://2130706433/hook", // 127.0.0.1 written as one number
        ] {
            assert_eq!(check_url(u).unwrap_err(), UrlProblem::PrivateAddress, "{u}");
        }
    }

    #[tokio::test]
    async fn resolver_blocks_names_that_lead_to_private_addresses() {
        let name: Name = "localhost".parse().unwrap();
        let result = PublicOnlyResolver.resolve(name).await;
        assert!(result.is_err());
    }
}
