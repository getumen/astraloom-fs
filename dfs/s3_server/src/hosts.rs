//! The hosts of the gateway (`S3_DOMAINS`), and what the one that a request is
//! sent to means: a domain itself, or a name in it, which is a bucket.

use axum::http::{header::HOST, HeaderMap};
use dfs_common::auth::decide::{self, Place};
use dfs_common::auth::unbounded::under;
use std::net::{Ipv4Addr, Ipv6Addr};

/// Without domains the bucket is always in the path, whatever the host.
#[derive(Debug, Clone, Default)]
pub struct Hosts(Vec<String>);

impl Hosts {
    /// From a list with commas. What `every_name_has_its_bucket` in
    /// formal/lean/Auth.lean asks of the domains is checked here.
    pub fn new(list: &str) -> Result<Self, String> {
        let mut domains: Vec<String> = Vec::new();
        for domain in list.split(',').map(str::trim).filter(|d| !d.is_empty()) {
            let domain = domain.to_ascii_lowercase();
            let label = |l: &str| {
                !l.is_empty()
                    && l.bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
            };
            if !domain.split('.').all(label) || domain.parse::<Ipv4Addr>().is_ok() {
                return Err(format!(
                    "S3_DOMAINS: {domain:?} is no domain: it has to be a name without a port, \
                     such as s3.example.com"
                ));
            }
            if !domains.contains(&domain) {
                domains.push(domain);
            }
        }
        let chars = |d: &String| d.chars().collect::<Vec<_>>();
        for a in &domains {
            if let Some(b) = domains.iter().find(|b| under(&chars(a), &chars(b))) {
                return Err(format!(
                    "S3_DOMAINS: {a} is a name in {b}, so it could be a bucket or a domain"
                ));
            }
        }
        Ok(Self(domains))
    }

    /// By the header `Host`, which every signature covers. Others that name a host
    /// (`X-Forwarded-Host`) do not count: anybody can write them.
    pub fn place(&self, headers: &HeaderMap) -> Place {
        if self.0.is_empty() {
            return Place::Path;
        }
        let mut hosts = headers.get_all(HOST).iter();
        match (hosts.next().map(|h| h.to_str()), hosts.next()) {
            (Some(Ok(host)), None) => match read(host) {
                Some((host, address)) => decide::place(&self.0, &host, address),
                None => Place::Unknown,
            },
            _ => Place::Unknown,
        }
    }
}

/// The host in lower case, without the port and without the dot that a full name
/// can end with, and whether it is an IP address.
fn read(value: &str) -> Option<(String, bool)> {
    let (host, port) = match value.rfind(':') {
        // Not one of those in an IPv6 address.
        Some(at) if !value[at..].contains(']') => (&value[..at], &value[at + 1..]),
        _ => (value, ""),
    };
    if !port.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    if let Some(v6) = host.strip_prefix('[') {
        let v6 = v6.strip_suffix(']')?;
        return v6.parse::<Ipv6Addr>().ok().map(|_| (v6.to_string(), true));
    }
    let host = host.strip_suffix('.').unwrap_or(host).to_ascii_lowercase();
    let address = host.parse::<Ipv4Addr>().is_ok();
    Some((host, address))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn place(domains: &str, hosts: &[&str]) -> Place {
        let mut headers = HeaderMap::new();
        for host in hosts {
            headers.append(HOST, host.parse().unwrap());
        }
        Hosts::new(domains).unwrap().place(&headers)
    }

    #[test]
    fn a_name_in_a_domain_is_a_bucket() {
        let domains = "s3.example.com, LOCALHOST";
        let bucket = |name: &str| Place::Bucket(name.to_string());
        for (host, want) in [
            ("s3.example.com", Place::Path),
            ("S3.Example.com.:443", Place::Path),
            ("localhost:9000", Place::Path),
            ("photos.s3.example.com", bucket("photos")),
            ("Photos.S3.example.com:9000", bucket("photos")),
            ("photos.s3.example.com.", bucket("photos")),
            ("my.photos.localhost:9000", bucket("my.photos")),
            // Clients do not put a bucket before an address.
            ("10.0.0.7:9000", Place::Path),
            ("[::1]:9000", Place::Path),
            ("[::1]", Place::Path),
        ] {
            assert_eq!(place(domains, &[host]), want, "{host}");
        }
        for host in [
            "",
            "example.com",
            "photos.example.com",
            "photoss3.example.com",
            ".s3.example.com",
            "ab.s3.example.com",
            "a/b.s3.example.com",
            "photos..s3.example.com",
            "me@photos.s3.example.com",
            "photos.s3.example.com:x",
            "photos.s3.example.com:1:2",
            "[photos].s3.example.com",
            "[photos.s3.example.com]",
        ] {
            assert_eq!(place(domains, &[host]), Place::Unknown, "{host}");
        }
        // One host, or it is not clear which one counts.
        assert_eq!(place(domains, &[]), Place::Unknown);
        let two = ["photos.localhost", "music.localhost"];
        assert_eq!(place(domains, &two), Place::Unknown);
    }

    #[test]
    fn without_domains_the_host_does_not_count() {
        for hosts in [&[][..], &["photos.s3.example.com"], &["a", "b"], &["?"]] {
            assert_eq!(place("", hosts), Place::Path);
        }
    }

    #[test]
    fn domains_that_are_not_clear_are_refused() {
        for wrong in [
            "https://s3.example.com",
            "s3.example.com:9000",
            ".example.com",
            "example.com.",
            "*.example.com",
            "10.0.0.7",
            "[::1]",
            "example.com,s3.example.com",
        ] {
            let err = Hosts::new(wrong).unwrap_err();
            assert!(err.contains("S3_DOMAINS"), "{err}");
        }
        assert_eq!(Hosts::new(" a.b, c ,,A.b").unwrap().0, ["a.b", "c"]);
    }
}
