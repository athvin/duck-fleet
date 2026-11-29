//! Diagnostic software attribution for one accepted statement.
use axum::http::HeaderMap;

const UNKNOWN: &str = "unknown";

#[derive(Clone, Debug)]
pub(crate) struct StatementSoftware {
    pub client_name: String,
    pub client_version: String,
    pub gateway_version: String,
}

fn label(value: Option<&str>) -> String {
    value
        .map(str::trim)
        .filter(|v| !v.is_empty() && v.len() <= 128 && !v.chars().any(char::is_control))
        .unwrap_or(UNKNOWN)
        .to_owned()
}

fn header<'a>(headers: &'a HeaderMap, key: &str) -> Option<&'a str> {
    std::str::from_utf8(headers.get(key)?.as_bytes()).ok()
}

impl Default for StatementSoftware {
    fn default() -> Self {
        Self {
            client_name: UNKNOWN.into(),
            client_version: UNKNOWN.into(),
            gateway_version: UNKNOWN.into(),
        }
    }
}

impl StatementSoftware {
    pub fn gateway(name: Option<&str>, version: Option<&str>) -> Self {
        let release = env!("CARGO_PKG_VERSION");
        let gateway_version =
            match option_env!("DUCKFLEET_BUILD_REVISION").filter(|s| !s.is_empty()) {
                Some(revision) => format!("{release}+{revision}"),
                None => release.to_owned(),
            };
        Self {
            client_name: label(name),
            client_version: label(version),
            gateway_version,
        }
    }

    pub fn http(headers: &HeaderMap) -> Self {
        let product = header(headers, "user-agent").and_then(|s| s.split_ascii_whitespace().next());
        let (name, version) = match product {
            Some(product) if !product.starts_with('(') => match product.split_once('/') {
                Some((name, version)) => (Some(name), Some(version)),
                None => (Some(product), None),
            },
            _ => (None, None),
        };
        Self::gateway(name, version)
    }

    pub fn pgwire(application_name: Option<&str>) -> Self {
        Self::gateway(application_name, None)
    }

    /// The gateway constructs these headers on its separately authenticated worker hop.
    pub fn forwarded(headers: &HeaderMap) -> Self {
        Self {
            client_name: label(header(headers, "x-duckfleet-client-name")),
            client_version: label(header(headers, "x-duckfleet-client-version")),
            gateway_version: label(header(headers, "x-duckfleet-gateway-version")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn caller_can_report_a_client_but_only_the_gateway_sets_its_version() {
        let mut headers = HeaderMap::new();
        headers.insert("user-agent", "dbt-duckfleet/0.1.12 ureq/3".parse().unwrap());
        headers.insert("x-duckfleet-gateway-version", "fake".parse().unwrap());
        let software = StatementSoftware::http(&headers);
        assert_eq!(
            (&*software.client_name, &*software.client_version),
            ("dbt-duckfleet", "0.1.12")
        );
        assert_ne!(software.gateway_version, "fake");
        assert!(
            software
                .gateway_version
                .starts_with(env!("CARGO_PKG_VERSION"))
        );
        assert_eq!(
            StatementSoftware::http(&HeaderMap::new()).client_name,
            "unknown"
        );
        assert_eq!(
            StatementSoftware::pgwire(Some("reporting psql")).client_version,
            "unknown"
        );
        assert_eq!(
            StatementSoftware::pgwire(Some("bad\nvalue")).client_name,
            "unknown"
        );
        assert_eq!(
            StatementSoftware::pgwire(Some(&"x".repeat(129))).client_name,
            "unknown"
        );
    }
}
