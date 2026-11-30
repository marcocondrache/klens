use super::*;
use crate::testing::{yaml, yaml_err};

#[test]
fn an_entry_reads_as_a_browser_names_its_host() {
    let hosts: Vec<AllowedHost> = yaml(
        "[KLENS.Example.com, 'klens.example.com:8443', 127.0.0.1, '10.0.0.7:8080', \
             '::1', '[::1]', '[0:0::1]:8080', 'b\u{fc}cher.example']",
    );

    assert_eq!(
        hosts.iter().map(ToString::to_string).collect::<Vec<_>>(),
        [
            "klens.example.com",
            "klens.example.com:8443",
            "127.0.0.1",
            "10.0.0.7:8080",
            "[::1]",
            "[::1]",
            "[::1]:8080",
            "xn--bcher-kva.example",
        ]
    );
}

#[test]
fn an_entry_that_names_no_single_host_is_refused() {
    for (entry, expected) in [
        (
            "'http://localhost'",
            "'http://localhost' must be a host and an optional port, with no scheme, path or user",
        ),
        (
            "'localhost/klens'",
            "'localhost/klens' must be a host and an optional port",
        ),
        (
            "'admin@localhost'",
            "'admin@localhost' must be a host and an optional port",
        ),
        (
            "'*.example.com'",
            "'*.example.com' has a wildcard, but each host must be listed in full",
        ),
        (
            "'fe80::1:65535'",
            "'fe80::1:65535' needs brackets around its IPv6 address, like [::1]:8080",
        ),
        ("'localhost:'", "'localhost:' has an invalid port"),
        ("'localhost:http'", "'localhost:http' has an invalid port"),
        ("'localhost:65536'", "'localhost:65536' has an invalid port"),
        ("'[::1]:'", "'[::1]:' has an invalid port"),
        ("'[::g]'", "'[::g]': invalid IPv6 address"),
        ("'256.0.0.1'", "'256.0.0.1': invalid IPv4 address"),
        (
            "'10.1'",
            "'10.1' must write its IPv4 address as four decimal numbers",
        ),
        (
            "'0x7f.0.0.1:8080'",
            "'0x7f.0.0.1:8080' must write its IPv4 address as four decimal numbers",
        ),
        (
            "'127.000.000.001'",
            "'127.000.000.001' must write its IPv4 address as four decimal numbers",
        ),
        (
            "'8080'",
            "'8080' must write its IPv4 address as four decimal numbers",
        ),
        (
            "'local host'",
            "'local host': invalid international domain name",
        ),
        ("''", "'': empty host"),
    ] {
        let error = yaml_err::<AllowedHost>(entry);
        assert!(error.starts_with(expected), "{entry}: {error}");
    }
}

#[test]
fn a_host_matches_by_name_or_address_and_by_port_only_when_it_names_one() {
    for (entry, authority, expected) in [
        ("localhost", "localhost", true),
        ("localhost", "localhost:8080", true),
        ("localhost", "LocalHost:9000", true),
        ("localhost", "localhost.example", false),
        ("localhost", "127.0.0.1", false),
        ("'klens.example.com:8443'", "klens.example.com:8443", true),
        ("'klens.example.com:8443'", "klens.example.com:8080", false),
        ("'klens.example.com:8443'", "klens.example.com", false),
        ("'klens.example.com:8443'", "other.example.com:8443", false),
        ("'b\u{fc}cher.example'", "XN--BCHER-KVA.example", true),
        ("127.0.0.1", "127.0.0.1:8080", true),
        ("127.0.0.1", "127.1", false),
        ("'::1'", "[::1]:8080", true),
        ("'::1'", "[0:0::1]", false),
        ("'::1'", "[::2]", false),
        ("'[::1]:8080'", "[::1]:8080", true),
        ("'[::1]:8080'", "[::1]:8081", false),
    ] {
        let host: AllowedHost = yaml(entry);
        let authority: Authority = authority.parse().expect("an authority");

        assert_eq!(host.allows(&authority), expected, "{entry} for {authority}");
    }
}
