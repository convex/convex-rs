use maplit::btreemap;

use super::*;

fn jwt(iat: u64, exp: u64) -> String {
    let claims = base64::encode_config(
        json!({ "iat": iat, "exp": exp }).to_string(),
        base64::URL_SAFE_NO_PAD,
    );
    format!("header.{claims}.signature")
}

#[test]
fn test_token_refresh_delay() {
    let now = Some(UNIX_EPOCH + Duration::from_secs(1_000_000));
    let delay = |iat, exp, now| token_refresh_delay(&AuthenticationToken::User(jwt(iat, exp)), now);
    assert_eq!(
        delay(1_000_000, 1_003_600, now),
        Some(Duration::from_secs(3590))
    );
    // A cached token is refreshed based on the time it has left.
    assert_eq!(
        delay(990_000, 1_000_100, now),
        Some(Duration::from_secs(90))
    );
    assert_eq!(delay(990_000, 999_000, now), Some(Duration::ZERO));
    // A fresh token ignores the local clock, which may run fast.
    assert_eq!(
        delay(990_000, 999_000, None),
        Some(Duration::from_secs(8990))
    );
    assert_eq!(delay(1_000_000, 1_000_005, now), None);
    let mut state = LocalSyncState::default();
    state.set_token(AuthenticationToken::User(jwt(0, u64::MAX)), now);
    assert_eq!(state.token_refresh_at, None);
    assert_eq!(
        token_refresh_delay(&AuthenticationToken::User("opaque".into()), now),
        None
    );
}

fn drain(client: &mut BaseConvexClient) -> Vec<ClientMessage> {
    std::iter::from_fn(|| client.pop_next_message()).collect()
}

#[tokio::test]
async fn test_refresh_auth_authenticates_with_the_fresh_token() {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let cached = jwt(now - 3000, now + 600);
    let fresh = jwt(now, now + 3600);
    let mut client = BaseConvexClient::new();
    let fresh_token = fresh.clone();
    client
        .set_auth_fetcher(Some(Box::new(move |force_refetch| {
            let token = if force_refetch { &fresh_token } else { &cached };
            let token = AuthenticationToken::User(token.clone());
            Box::pin(async move { Ok(token) })
        })))
        .await;
    assert!(client.auth_refresh_at().unwrap() <= Instant::now() + Duration::from_secs(590));
    let mut result = client.mutation("messages:send".parse().unwrap(), btreemap! {});
    drain(&mut client);

    let token = client.start_auth_refresh().unwrap().await;
    client.finish_auth_refresh(token);
    assert!(matches!(
        drain(&mut client).as_slice(),
        [ClientMessage::Authenticate { token: AuthenticationToken::User(token), .. }]
            if token == &fresh
    ));
    assert!(client.auth_refresh_at().unwrap() > Instant::now() + Duration::from_secs(3500));

    let token = client.start_auth_refresh().unwrap().await;
    client.finish_auth_refresh(token);
    assert!(drain(&mut client).is_empty());

    // Refreshing the token must not fail an in-flight mutation as an auth change.
    assert!(client.resend_ongoing_queries_mutations().await.is_none());
    assert!(result.try_recv().is_err());
    assert!(matches!(
        drain(&mut client).as_slice(),
        [
            ClientMessage::Authenticate { .. },
            ClientMessage::ModifyQuerySet { .. },
            ClientMessage::Mutation { request_id: 0, .. },
        ]
    ));
}
