use serde::Deserialize;
use thiserror::Error;

use crate::net::{self, UrlProblem};

/// The longest URL we accept (1 KB).
pub const MAX_URL_LEN: usize = 1024;

/// Secret length limits. 64 characters fits a 256-bit secret written as hex.
pub const MIN_SECRET_LEN: usize = 16;
pub const MAX_SECRET_LEN: usize = 64;

/// What a customer sends us when they register a new endpoint.
#[derive(Debug, Clone, Deserialize)]
pub struct NewEndpoint {
    pub url: String,
    pub secret: String,
    pub max_per_second: u32,
}

/// Reasons a NewEndpoint can be rejected.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum ValidationError {
    #[error("url must start with https://")]
    UrlNotHttps,

    #[error("url is not a valid URL with a host")]
    UrlInvalid,

    #[error("url must not contain a username or password")]
    UrlHasCredentials,

    #[error("url must point to a public internet address")]
    UrlPrivateAddress,

    #[error("url must be at most 1024 characters")]
    UrlTooLong,

    #[error("secret must be at least 16 characters")]
    SecretTooShort,

    #[error("secret must be at most 64 characters")]
    SecretTooLong,

    #[error("max_per_second must be between 1 and 1000")]
    RateOutOfRange,
}

impl NewEndpoint {
    /// Checks the endpoint. Returns Ok(()) if it is valid,
    /// or the first mistake found.
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.url.len() > MAX_URL_LEN {
            return Err(ValidationError::UrlTooLong);
        }

        // Parse the URL properly and block private addresses (SSRF protection).
        net::check_url(&self.url).map_err(|p| match p {
            UrlProblem::NotHttps => ValidationError::UrlNotHttps,
            UrlProblem::Invalid | UrlProblem::NoHost => ValidationError::UrlInvalid,
            UrlProblem::HasCredentials => ValidationError::UrlHasCredentials,
            UrlProblem::PrivateAddress => ValidationError::UrlPrivateAddress,
        })?;

        if self.secret.len() < MIN_SECRET_LEN {
            return Err(ValidationError::SecretTooShort);
        }

        if self.secret.len() > MAX_SECRET_LEN {
            return Err(ValidationError::SecretTooLong);
        }

        if self.max_per_second < 1 || self.max_per_second > 1000 {
            return Err(ValidationError::RateOutOfRange);
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A valid endpoint we can copy and break on purpose.
    fn good() -> NewEndpoint {
        NewEndpoint {
            url: "https://example.com/hook".to_string(),
            secret: "0123456789abcdef".to_string(),
            max_per_second: 10,
        }
    }

    #[test]
    fn good_endpoint_is_valid() {
        assert_eq!(good().validate(), Ok(()));
    }

    #[test]
    fn http_url_is_rejected() {
        let mut ep = good();
        ep.url = "http://example.com/hook".to_string();
        assert_eq!(ep.validate(), Err(ValidationError::UrlNotHttps));
    }

    #[test]
    fn very_long_url_is_rejected() {
        let mut ep = good();
        ep.url = format!("https://example.com/{}", "a".repeat(2000));
        assert_eq!(ep.validate(), Err(ValidationError::UrlTooLong));
    }

    #[test]
    fn short_secret_is_rejected() {
        let mut ep = good();
        ep.secret = "abc".to_string();
        assert_eq!(ep.validate(), Err(ValidationError::SecretTooShort));
    }

    #[test]
    fn very_long_secret_is_rejected() {
        let mut ep = good();
        ep.secret = "a".repeat(65);
        assert_eq!(ep.validate(), Err(ValidationError::SecretTooLong));
    }

    #[test]
    fn zero_rate_is_rejected() {
        let mut ep = good();
        ep.max_per_second = 0;
        assert_eq!(ep.validate(), Err(ValidationError::RateOutOfRange));
    }

    #[test]
    fn private_address_url_is_rejected() {
        let mut ep = good();
        ep.url = "https://169.254.169.254/latest/meta-data/".to_string();
        assert_eq!(ep.validate(), Err(ValidationError::UrlPrivateAddress));
    }

    #[test]
    fn url_without_host_is_rejected() {
        let mut ep = good();
        ep.url = "https://".to_string();
        assert_eq!(ep.validate(), Err(ValidationError::UrlInvalid));
    }
}
