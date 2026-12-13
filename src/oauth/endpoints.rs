//! Common OAuth URL syntax. Each transport applies its own destination policy.
pub(crate) fn parse(raw: &str, label: &str) -> Result<url::Url, String> {
    let parsed = url::Url::parse(raw).map_err(|error| format!("invalid {label} URL: {error}"))?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(format!("{label} URL must not contain userinfo"));
    }
    if parsed.fragment().is_some() {
        return Err(format!("{label} URL must not contain a fragment"));
    }
    Ok(parsed)
}

pub(crate) fn https(raw: &str, label: &str) -> Result<url::Url, String> {
    let url = parse(raw, label)?;
    if url.scheme() != "https" {
        return Err(format!("{label} URL must use HTTPS"));
    }
    Ok(url)
}
