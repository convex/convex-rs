//! Who an auth token belongs to, as its JWT says. The server verifies the JWT.
//! Here its claims only decide which saved results to show and which requests
//! to send again.
use convex_sync_types::AuthenticationToken;
use serde_json::{
    Map,
    Value as JsonValue,
};

/// Claims that can change when a token is refreshed for the same user and
/// session: when it was issued and expires, its id, hashes of the tokens
/// issued with it, and when the user signed in or changed their profile. In
/// Clerk's tokens, `fva` is how long ago the user verified their sign-in.
const CLAIMS_THAT_REFRESHING_CHANGES: [&str; 10] = [
    "at_hash",
    "auth_time",
    "c_hash",
    "exp",
    "fva",
    "iat",
    "jti",
    "nbf",
    "nonce",
    "updated_at",
];

/// The user `token` belongs to: its JWT's issuer and subject, which stay the
/// same when it's refreshed. `None` if the user can't be identified.
pub(super) fn owner(token: &AuthenticationToken) -> Option<String> {
    match token {
        AuthenticationToken::None => Some("anonymous".to_owned()),
        AuthenticationToken::User(jwt) => {
            let claims = claims(jwt)?;
            let issuer = claims.get("iss")?.as_str()?;
            let subject = claims.get("sub")?.as_str()?;
            Some(format!("user:{issuer}|{subject}"))
        },
        AuthenticationToken::Admin(_, None) => Some("admin".to_owned()),
        AuthenticationToken::Admin(_, Some(acting_as)) => {
            Some(format!("admin:{}", acting_as.token_identifier.0))
        },
    }
}

/// Whether `refreshed` is `token` after a refresh, so functions see the same
/// identity and a request made with one can be sent with the other.
///
/// All other claims have to be equal too, not only the user's: a token for the
/// same user can be for another organization. `false` if it's unclear, and if
/// either is no token, since requests made without one can be those of a user
/// whose token couldn't be fetched yet.
pub(super) fn is_same_identity(
    token: &AuthenticationToken,
    refreshed: &AuthenticationToken,
) -> bool {
    if matches!(token, AuthenticationToken::None) || matches!(refreshed, AuthenticationToken::None)
    {
        return false;
    }
    if token == refreshed {
        return true;
    }
    let (AuthenticationToken::User(jwt), AuthenticationToken::User(refreshed_jwt)) =
        (token, refreshed)
    else {
        return false;
    };
    let (Some(mut claims), Some(mut refreshed_claims)) = (claims(jwt), claims(refreshed_jwt))
    else {
        return false;
    };
    for claim in CLAIMS_THAT_REFRESHING_CHANGES {
        claims.remove(claim);
        refreshed_claims.remove(claim);
    }
    owner(token).is_some() && claims == refreshed_claims
}

/// Whether `token` and `next` belong to the same user, or are both no token.
/// `false` if it's unclear.
pub(super) fn is_same_user(token: &AuthenticationToken, next: &AuthenticationToken) -> bool {
    let user = owner(token);
    user.is_some() && user == owner(next)
}

/// Whether `token` belongs to a user and `next` to someone else or to nobody.
///
/// `false` if either is a token without an issuer and a subject, which the
/// server rejects. Also `false` if `token` is no token, since requests made
/// without one can be those of a user whose token couldn't be fetched yet.
pub(crate) fn is_someone_else(token: &AuthenticationToken, next: &AuthenticationToken) -> bool {
    if matches!(token, AuthenticationToken::None) {
        return false;
    }
    let (Some(user), Some(next_user)) = (owner(token), owner(next)) else {
        return false;
    };
    user != next_user
}

/// The claims in `jwt`, or `None` if it isn't a JWT.
fn claims(jwt: &str) -> Option<Map<String, JsonValue>> {
    let payload = jwt.split('.').nth(1)?;
    let payload = base64::decode_config(payload, base64::URL_SAFE_NO_PAD).ok()?;
    serde_json::from_slice(&payload).ok()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn token(claims: JsonValue) -> AuthenticationToken {
        let payload = base64::encode_config(claims.to_string(), base64::URL_SAFE_NO_PAD);
        AuthenticationToken::User(format!("header.{payload}.signature"))
    }

    #[test]
    fn test_a_refreshed_token_has_the_same_identity() {
        let first = token(json!({
            "iss": "https://auth.example.com", "sub": "alice", "org_id": "acme",
            "iat": 1, "exp": 61, "jti": "a", "fva": [1, -1],
        }));
        let refreshed = token(json!({
            "iss": "https://auth.example.com", "sub": "alice", "org_id": "acme",
            "iat": 50, "exp": 110, "jti": "b", "fva": [2, -1], "nbf": 40,
        }));
        assert!(is_same_identity(&first, &refreshed));
        assert_eq!(owner(&first), owner(&refreshed));
    }

    #[test]
    fn test_tokens_with_other_claims_have_different_identities() {
        let alice = json!({
            "iss": "https://auth.example.com", "sub": "alice", "org_id": "acme", "iat": 1,
        });
        for (claim, value) in [
            ("iss", json!("https://other.example.com")),
            ("sub", json!("bob")),
            ("org_id", json!("initech")),
            ("role", json!("admin")),
        ] {
            let mut other = alice.clone();
            other[claim] = value;
            assert!(
                !is_same_identity(&token(alice.clone()), &token(other)),
                "{claim}"
            );
        }
    }

    #[test]
    fn test_someone_else_is_another_issuer_or_subject() {
        let user = |subject: &str, organization: &str| {
            token(json!({
                "iss": "https://auth.example.com", "sub": subject, "org_id": organization,
            }))
        };
        let alice = user("alice", "acme");
        assert!(is_someone_else(&alice, &user("bob", "acme")));
        assert!(is_someone_else(&alice, &AuthenticationToken::None));
        assert!(!is_someone_else(&alice, &user("alice", "initech")));
        assert!(!is_someone_else(&AuthenticationToken::None, &alice));
        let opaque = AuthenticationToken::User("opaque".into());
        assert!(!is_someone_else(&opaque, &alice));
        assert!(!is_someone_else(&alice, &opaque));
    }

    #[test]
    fn test_tokens_that_identify_nobody_have_the_same_identity_only_if_equal() {
        let opaque = |token: &str| AuthenticationToken::User(token.into());
        assert!(is_same_identity(&opaque("a"), &opaque("a")));
        assert!(!is_same_identity(&opaque("a"), &opaque("b")));
        let no_subject = |iat: u64| token(json!({ "iss": "https://auth.example.com", "iat": iat }));
        assert!(!is_same_identity(&no_subject(1), &no_subject(2)));
        // Signing in or out, or setting no token again, as when a fetch
        // fails.
        let none = AuthenticationToken::None;
        assert!(!is_same_identity(&none, &none));
        assert!(!is_same_identity(&none, &opaque("a")));
        assert!(!is_same_identity(&opaque("a"), &none));
    }
}
