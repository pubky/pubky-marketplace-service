//! The Paykit client against upstream `pubky/paykit-server` (rc9 plus #55):
//! the request-preimage signature and the signed `POST /setup/status`
//! seller-readiness call, selected by `PaykitApi::Upstream`. The fork API
//! stays the default and is covered by the existing suites.
//!
//! Upstream references (`pubky/paykit-server` PR #55 head `a109148`):
//! - verifier and preimage: `paykit-server/src/http/auth.rs`
//! - `/setup/status`: `paykit-server/src/http/setup_status.rs` and
//!   `paykit-server/tests/setup_status.rs` (the test vector below)

mod common;

use axum::http::StatusCode;
use base64::Engine;
use common::paykit_review::{
    auction_winning_order, create_sat_order, enable_bitcoin as enable_bitcoin_for_review, poll_now,
};
use common::*;
use ed25519_dalek::{Signer, SigningKey, Verifier};
use marketplace_service::clock::Clock;
use marketplace_service::expiry::expire_due_reservations;
use marketplace_service::paykit_attempts::{
    list_needs_review, resolve_needs_review, ListedEntry, ReviewOutcome,
};
use marketplace_service::payments::{
    paykit_signature_preimage, upstream_attempt_reference, upstream_operation_id, PaykitApi,
    PaykitClient, PaykitLifecycleTarget, PaykitPrepared, PaykitRequestError, PaykitStatusOutcome,
};
use marketplace_service::resolve_delivery::deliver_due_resolve_rows;
use marketplace_service::workers::{drain_outbox, expire_due_payment_windows};
use serde_json::{json, Value};
use sqlx::PgPool;

const SELLER: &str = "gy1wnkhfwezwdnawnur1bc3kw1x3jf5ggjj3cm37e31i5ntq3pco";
const REFERENCE: &str = "0R8Y7ZQ3M5N9K2VJ6W4X1T8S0P";

#[derive(sqlx::FromRow)]
struct PersistedUpstreamBind {
    paykit_invoice_id: Option<uuid::Uuid>,
    paykit_api: Option<String>,
    paykit_payment_reference: Option<uuid::Uuid>,
    paykit_operation_id: Option<String>,
    paykit_payment_window_seconds: Option<i32>,
    paykit_asset: Option<String>,
    paykit_stack_id: Option<String>,
    paykit_stack_endpoint: Option<String>,
    paykit_activation_state: Option<String>,
}

#[derive(sqlx::FromRow)]
struct RolledBackBind {
    state: String,
    payment_method: Option<String>,
    stock_held: bool,
    hold_expires_at: Option<chrono::DateTime<chrono::Utc>>,
    paykit_invoice_id: Option<uuid::Uuid>,
    activation_intents: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
struct SupportIdentity {
    payment_reference: uuid::Uuid,
    operation_id: String,
    payment_window_seconds: i32,
    asset: String,
}

async fn order_support_identity(pool: &PgPool, order_id: uuid::Uuid) -> SupportIdentity {
    sqlx::query_as(
        "SELECT paykit_payment_reference AS payment_reference, \
         paykit_operation_id AS operation_id, \
         paykit_payment_window_seconds AS payment_window_seconds, \
         paykit_asset AS asset FROM orders WHERE id = $1",
    )
    .bind(order_id)
    .fetch_one(pool)
    .await
    .expect("complete upstream support identity")
}

/// `paykit-server/tests/setup_status.rs`: `SigningKey::from_bytes(&[7; 32])`,
/// `CREATOR`, `canonical_body()`, and `signed_request()` over
/// `signature_preimage("POST", "/setup/status", &body)`.
const UPSTREAM_CREATOR: &str = "pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy";
const UPSTREAM_BODY: &str =
    r#"{"creator":"pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy"}"#;
/// `signature_preimage("POST", "/setup/status", UPSTREAM_BODY)` and its
/// Ed25519 signature under that key, produced by upstream's own
/// `paykit_server::http::auth::signature_preimage` at PR #55 head `a109148`.
const UPSTREAM_PREIMAGE_HEX: &str = "7061796b69742d687474702d7369676e61747572652d763100504f5354002f73657475702f737461747573007b2263726561746f72223a227075626b79746b7271387a6d77623861336d396b313563737533713137716d6667716e703964736b6272673975713172796470797870377179227d";
const UPSTREAM_SIGNATURE: &str =
    "uGwZVTdCxIRugXQo2gui7dAz7Ude3mobvcretytsMx55Iyr3rCzLEm-rwpfJcphCTPOj6VAzD4sNMr2wT60OAw";
const STATUS_INVOICE: uuid::Uuid = uuid::Uuid::from_u128(0x4c6e66c7_8a8b_4d54_b97b_340cedb3e1d0);
const STATUS_BODY: &str = r#"{"creator":"pubkygy1wnkhfwezwdnawnur1bc3kw1x3jf5ggjj3cm37e31i5ntq3pco","invoice_id":"4c6e66c7-8a8b-4d54-b97b-340cedb3e1d0"}"#;
const STATUS_SIGNATURE: &str =
    "wis1mgbBnXe1u13cnM9-CUbS4EoT2q39_SlAnyQUgErHnQflpbEwyoM6AkP6wlD5sN-rQx14BVw7CUGSaznUAQ";

fn producer_status_fixture() -> Value {
    json!({
        "activated_at": "1970-01-01T00:00:00Z",
        "bitcoin": {
            "amount_matched": true,
            "confirmations": 3,
            "observed_sats": 50_000,
            "paid_on_time": true,
            "txid": "0000000000000000000000000000000000000000000000000000000000000001"
        },
        "invoice_id": STATUS_INVOICE,
        "outcome": "paid_manually",
        "payment_deadline": "1970-01-02T00:00:00Z",
        "payment_state": "confirmed",
        "proposal_delivery_state": "delivered",
        "request_state": "accepted",
        "resolved_at": "1970-01-01T02:00:00Z",
        "state": "active"
    })
}

fn upstream_client(paykit: &FakePaykit) -> PaykitClient {
    PaykitClient::new(&paykit.base_url, TEST_PAYKIT_SIGNING_SEED)
        .expect("paykit client")
        .with_api(PaykitApi::Upstream)
}

async fn upstream_paykit() -> FakePaykit {
    let paykit = spawn_fake_paykit().await;
    paykit.use_upstream_api();
    paykit
}

fn hex_of(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[test]
fn preimage_and_signature_match_the_bytes_upstream_signs_in_its_own_test() {
    assert_eq!(
        UPSTREAM_BODY,
        format!(r#"{{"creator":"{UPSTREAM_CREATOR}"}}"#)
    );
    let preimage = paykit_signature_preimage("POST", "/setup/status", UPSTREAM_BODY.as_bytes());
    assert_eq!(hex_of(&preimage), UPSTREAM_PREIMAGE_HEX);
    assert!(
        preimage.starts_with(b"paykit-http-signature-v1\0POST\0/setup/status\0{"),
        "domain, upper-case method, path and raw body, NUL separated"
    );

    let key = SigningKey::from_bytes(&[7; 32]);
    let signature =
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(key.sign(&preimage).to_bytes());
    assert_eq!(signature, UPSTREAM_SIGNATURE);
}

#[test]
fn the_preimage_binds_method_path_and_body() {
    let body = UPSTREAM_BODY.as_bytes();
    let base = paykit_signature_preimage("POST", "/setup/status", body);
    assert_eq!(
        paykit_signature_preimage("post", "/setup/status", body),
        base,
        "the method is upper-cased"
    );
    for other in [
        paykit_signature_preimage("GET", "/setup/status", body),
        paykit_signature_preimage("POST", "/transactions/status", body),
        paykit_signature_preimage("POST", "/setup/status", br#"{"creator":"x"}"#),
        body.to_vec(),
    ] {
        assert_ne!(other, base);
    }
    let key = SigningKey::from_bytes(&[7; 32]);
    let signature = key.sign(&base);
    assert!(
        key.verifying_key().verify(body, &signature).is_err(),
        "a signature over the preimage never verifies over the bare body"
    );
}

#[test]
fn the_api_setting_parses_fork_and_upstream_only() {
    assert_eq!(PaykitApi::default(), PaykitApi::Fork);
    assert_eq!(PaykitApi::parse("fork").unwrap(), PaykitApi::Fork);
    assert_eq!(
        PaykitApi::parse(" upstream\n").unwrap(),
        PaykitApi::Upstream
    );
    for bad in ["", "Upstream", "rc9", "both"] {
        assert!(PaykitApi::parse(bad).is_err(), "{bad:?}");
    }
}

#[tokio::test]
async fn setup_status_asks_for_btc_with_a_signed_closed_canonical_body() {
    let paykit = upstream_paykit().await;
    paykit.set_claimed(SELLER);
    assert_eq!(
        upstream_client(&paykit).seller_ready(SELLER).await,
        Ok(true)
    );

    let calls = paykit.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].method, "POST");
    assert_eq!(calls[0].path, "/setup/status");
    assert_eq!(
        calls[0].body,
        json!({ "asset": "BTC", "creator": format!("pubky{SELLER}") })
    );
}

#[tokio::test]
async fn bitcoin_is_offered_only_on_exactly_ready() {
    let paykit = upstream_paykit().await;
    let client = upstream_client(&paykit);
    for (status, expected) in [
        ("ready", Ok(true)),
        ("setup_required", Ok(false)),
        ("unavailable", Err(PaykitRequestError::Unavailable)),
        ("Ready", Err(PaykitRequestError::Unavailable)),
        ("degraded", Err(PaykitRequestError::Unavailable)),
        ("", Err(PaykitRequestError::Unavailable)),
    ] {
        paykit.set_setup_status(SELLER, status);
        assert_eq!(client.seller_ready(SELLER).await, expected, "{status:?}");
    }
}

#[tokio::test]
async fn a_non_2xx_or_off_contract_answer_is_an_outage_never_ready() {
    let paykit = upstream_paykit().await;
    paykit.set_claimed(SELLER);
    let client = upstream_client(&paykit);
    for status in [400, 401, 404, 429, 500, 503] {
        paykit.fail_setup_status_with(status);
        assert_eq!(
            client.seller_ready(SELLER).await,
            Err(PaykitRequestError::Unavailable),
            "{status}"
        );
    }
    paykit.clear_setup_status_failure();
    for body in [
        json!({}),
        json!({ "status": 7 }),
        json!({ "status": "ready", "extra": true }),
        json!(["ready"]),
    ] {
        paykit.set_setup_status_body(body.clone());
        assert_eq!(
            client.seller_ready(SELLER).await,
            Err(PaykitRequestError::Unavailable),
            "{body}"
        );
    }
}

#[tokio::test]
async fn an_unreachable_paykit_server_is_an_outage() {
    let client = PaykitClient::new("http://127.0.0.1:1", TEST_PAYKIT_SIGNING_SEED)
        .expect("paykit client")
        .with_api(PaykitApi::Upstream);
    assert_eq!(
        client.seller_ready(SELLER).await,
        Err(PaykitRequestError::Unavailable)
    );
}

/// `paykit-server/src/http/health.rs` `ReadyResponse` at rc9 and #55: the
/// rail gate is the same public `GET /health/ready` in both APIs.
fn upstream_ready_body(status: &str, electrum: &str) -> Value {
    json!({
        "status": status,
        "postgres": "ready",
        "electrum": electrum,
        "paykit_delivery": "ready",
        "outbox": "ready",
    })
}

#[tokio::test]
async fn the_rail_gate_reads_upstream_health_ready_in_upstream_mode() {
    let paykit = upstream_paykit().await;
    let client = upstream_client(&paykit);
    for (body, expected) in [
        (upstream_ready_body("ready", "ready"), true),
        (upstream_ready_body("degraded", "ready"), false),
        (upstream_ready_body("degraded", "degraded"), false),
    ] {
        paykit.set_rail_health(body.clone());
        assert_eq!(client.rail_health().await, Ok(expected), "{body}");
    }
    paykit.set_rail_health(upstream_ready_body("not_ready", "not_ready"));
    paykit.fail_rail_health();
    assert_eq!(
        client.rail_health().await,
        Err(PaykitRequestError::Unavailable),
        "upstream answers 503 when not ready"
    );
}

/// The entry as the listing gives it now, without a version if none waits there.
async fn listed_entry(pool: &PgPool, order_id: uuid::Uuid, invoice_id: uuid::Uuid) -> ListedEntry {
    let version = list_needs_review(pool)
        .await
        .expect("queue")
        .into_iter()
        .find(|entry| (entry.order_id, entry.invoice_id) == (order_id, invoice_id))
        .map(|entry| entry.version)
        .unwrap_or_default();
    ListedEntry {
        order_id,
        invoice_id,
        version,
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn the_public_rail_flag_follows_upstream_health_ready(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool).await;
    for (body, expected) in [
        (upstream_ready_body("ready", "ready"), true),
        (upstream_ready_body("degraded", "ready"), false),
    ] {
        paykit.set_rail_health(body);
        app.clock.advance_seconds(16);
        let (status, config) = get_public_config(&app, &new_actor(&app).await.pubky).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(config["bitcoin_offer_available"], json!(expected));
    }
}

#[tokio::test]
async fn upstream_signs_every_request_with_the_preimage() {
    let paykit = upstream_paykit().await;
    let client = upstream_client(&paykit);
    assert_eq!(
        client.payment_status(SELLER, REFERENCE).await,
        PaykitStatusOutcome::Unavailable
    );
    assert!(
        paykit.calls().is_empty(),
        "a Marketplace UUID is never guessed to be a Locks bundle_id"
    );
}

#[tokio::test]
async fn marketplace_status_matches_reviewed_producer_fixture_and_signature_bytes() {
    let preimage = paykit_signature_preimage(
        "POST",
        "/marketplace/payment-requests/status",
        STATUS_BODY.as_bytes(),
    );
    let signature = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .encode(SigningKey::from_bytes(&[7; 32]).sign(&preimage).to_bytes());
    assert_eq!(signature, STATUS_SIGNATURE);

    let paykit = upstream_paykit().await;
    paykit.set_marketplace_status(STATUS_INVOICE, producer_status_fixture());
    let client = upstream_client(&paykit);

    let (outcome, delivery) = client
        .marketplace_payment_status(
            SELLER,
            STATUS_INVOICE,
            Some("1970-01-02T00:00:00Z".parse().unwrap()),
            false,
        )
        .await;
    assert_eq!(
        delivery,
        Some(marketplace_service::payments::PaykitDeliveryState::Delivered)
    );
    assert!(matches!(
        outcome,
        PaykitStatusOutcome::Confirmed {
            amount_matched: true,
            facts
        } if facts.allocation_mode == "exclusive"
            && !facts.late_settlement
            && facts.observation.txid.as_deref()
                == Some("0000000000000000000000000000000000000000000000000000000000000001")
            && facts.observation.observed_sats == Some(50_000)
            && facts.observation.confirmations == Some(3)
    ));

    let call = paykit.calls().pop().expect("one status call");
    assert_eq!(call.method, "POST");
    assert_eq!(call.path, "/marketplace/payment-requests/status");
    assert_eq!(serde_json::to_string(&call.body).unwrap(), STATUS_BODY);
    assert_eq!(
        call.body,
        json!({"creator": format!("pubky{SELLER}"), "invoice_id": STATUS_INVOICE})
    );
}

#[tokio::test]
async fn marketplace_status_fails_closed_on_schema_identity_deadline_and_service_errors() {
    let deadline = Some("1970-01-02T00:00:00Z".parse().unwrap());
    for malformed in [
        {
            let mut value = producer_status_fixture();
            value["extra"] = json!(true);
            value
        },
        {
            let mut value = producer_status_fixture();
            value["invoice_id"] = json!(uuid::Uuid::new_v4());
            value
        },
        {
            let mut value = producer_status_fixture();
            value["payment_deadline"] = json!("1970-01-03T00:00:00Z");
            value
        },
        {
            let mut value = producer_status_fixture();
            value["request_state"] = json!("unknown");
            value
        },
        {
            let mut value = producer_status_fixture();
            value["proposal_delivery_state"] = json!("retrying");
            value
        },
        {
            let mut value = producer_status_fixture();
            value["payment_state"] = Value::Null;
            value["bitcoin"]["confirmations"] = json!(0);
            value
        },
    ] {
        let paykit = upstream_paykit().await;
        paykit.set_marketplace_status(STATUS_INVOICE, malformed);
        assert_eq!(
            upstream_client(&paykit)
                .marketplace_payment_status(SELLER, STATUS_INVOICE, deadline, false)
                .await
                .0,
            PaykitStatusOutcome::Unavailable
        );
    }

    for (status, code) in [(409, "conflict"), (503, "unavailable")] {
        let paykit = upstream_paykit().await;
        paykit.fail_marketplace_status_with(status, code);
        assert_eq!(
            upstream_client(&paykit)
                .marketplace_payment_status(SELLER, STATUS_INVOICE, deadline, false)
                .await,
            (PaykitStatusOutcome::Unavailable, None)
        );
    }
}

#[tokio::test]
async fn marketplace_status_routes_late_matching_money_as_late_evidence() {
    let deadline = Some("1970-01-02T00:00:00Z".parse().unwrap());
    for mutate in ["late", "expired", "late and unanswered"] {
        let paykit = upstream_paykit().await;
        let mut fixture = producer_status_fixture();
        match mutate {
            "late" => fixture["bitcoin"]["paid_on_time"] = json!(false),
            "expired" => fixture["payment_state"] = json!("expired"),
            "late and unanswered" => {
                fixture["request_state"] = json!("proposal_expired");
                fixture["bitcoin"]["paid_on_time"] = json!(false);
            }
            _ => unreachable!(),
        }
        paykit.set_marketplace_status(STATUS_INVOICE, fixture);
        let outcome = upstream_client(&paykit)
            .marketplace_payment_status(SELLER, STATUS_INVOICE, deadline, false)
            .await
            .0;
        assert!(
            matches!(
                &outcome,
                PaykitStatusOutcome::Confirmed {
                    amount_matched: true,
                    facts
                } if facts.late_settlement
            ),
            "{mutate}: {outcome:?}"
        );
    }
}

/// What became of a request says nothing about a Bitcoin payment on it: a
/// declined or canceled one reads as an accepted one.
#[tokio::test]
async fn marketplace_status_reads_a_payment_on_a_declined_request_like_on_an_accepted_one() {
    let deadline = Some("1970-01-02T00:00:00Z".parse().unwrap());
    for (payment_state, confirmations, paid_on_time, amount_matched) in [
        ("detected", 0, true, true),
        ("confirmed", 1, true, true),
        ("expired", 0, false, true),
        ("expired", 1, false, true),
        ("detected", 0, false, false),
        ("confirmed", 1, false, false),
        ("expired", 1, false, false),
    ] {
        let read = async |request_state: &str| {
            let mut report = producer_status_fixture();
            report["request_state"] = json!(request_state);
            report["payment_state"] = json!(payment_state);
            report["bitcoin"]["confirmations"] = json!(confirmations);
            report["bitcoin"]["paid_on_time"] = json!(paid_on_time);
            report["bitcoin"]["amount_matched"] = json!(amount_matched);
            let paykit = upstream_paykit().await;
            paykit.set_marketplace_status(STATUS_INVOICE, report);
            upstream_client(&paykit)
                .marketplace_payment_status(SELLER, STATUS_INVOICE, deadline, false)
                .await
                .0
        };
        let accepted = read("accepted").await;
        if (payment_state, confirmations, amount_matched) == ("expired", 1, false) {
            assert!(
                matches!(
                    &accepted,
                    PaykitStatusOutcome::Confirmed {
                        amount_matched: false,
                        ..
                    }
                ),
                "a short payment in a block is money: {accepted:?}"
            );
        }
        assert_ne!(accepted, PaykitStatusOutcome::Unavailable);
        for request_state in ["rejected", "canceled"] {
            assert_eq!(
                read(request_state).await,
                accepted,
                "{request_state}, {payment_state}, {confirmations} confirmations, on time \
                 {paid_on_time}, amount matched {amount_matched}"
            );
        }
    }
}

/// A payment of the right amount in no block yet is only seen, however late it
/// is and whatever became of its request. Only its time makes it late.
#[tokio::test]
async fn marketplace_status_never_takes_a_payment_in_no_block_for_money() {
    let deadline = Some("1970-01-02T00:00:00Z".parse().unwrap());
    for (request_state, order_cancelled, paid_on_time) in [
        (Some("accepted"), false, true),
        (Some("proposed"), false, true),
        (Some("proposal_expired"), false, true),
        (None, false, true),
        (Some("rejected"), false, true),
        (Some("canceled"), false, true),
        (Some("canceled"), true, true),
        (Some("accepted"), false, false),
        (Some("proof_submitted"), false, false),
        (Some("proposed"), false, false),
        (Some("proposal_expired"), false, false),
        (Some("rejected"), false, false),
        (Some("canceled"), true, false),
    ] {
        let mut report = producer_status_fixture();
        report["request_state"] = json!(request_state);
        report["payment_state"] = json!(if paid_on_time { "detected" } else { "expired" });
        report["bitcoin"]["confirmations"] = json!(0);
        report["bitcoin"]["paid_on_time"] = json!(paid_on_time);
        let paykit = upstream_paykit().await;
        paykit.set_marketplace_status(STATUS_INVOICE, report);
        let outcome = upstream_client(&paykit)
            .marketplace_payment_status(SELLER, STATUS_INVOICE, deadline, order_cancelled)
            .await
            .0;
        assert!(
            matches!(
                &outcome,
                PaykitStatusOutcome::Detected { facts } if facts.late_settlement != paid_on_time
            ),
            "{request_state:?}, order cancelled {order_cancelled}, on time {paid_on_time}: \
             {outcome:?}"
        );
    }
}

#[tokio::test]
async fn marketplace_status_distinguishes_acceptance_lag_from_manual_review_states() {
    let deadline = Some("1970-01-02T00:00:00Z".parse().unwrap());
    for request_state in [Some("proposed"), Some("proposal_expired"), None] {
        let paykit = upstream_paykit().await;
        let mut fixture = producer_status_fixture();
        fixture["request_state"] = request_state.map_or(Value::Null, |state| json!(state));
        paykit.set_marketplace_status(STATUS_INVOICE, fixture);
        let outcome = upstream_client(&paykit)
            .marketplace_payment_status(SELLER, STATUS_INVOICE, deadline, false)
            .await
            .0;
        assert!(
            matches!(
                &outcome,
                PaykitStatusOutcome::AcceptancePending { facts } if !facts.late_settlement
            ),
            "{request_state:?}: {outcome:?}"
        );
    }

    for (status, code) in [(503, "recovery_required"), (409, "invalid_conflict")] {
        let paykit = upstream_paykit().await;
        paykit.fail_marketplace_status_with(status, code);
        assert!(matches!(
            upstream_client(&paykit)
                .marketplace_payment_status(SELLER, STATUS_INVOICE, deadline, false)
                .await
                .0,
            PaykitStatusOutcome::ManualReview { reason, observation: None } if reason == code
        ));
    }

    for (status, code) in [(503, "unavailable"), (409, "conflict")] {
        let paykit = upstream_paykit().await;
        paykit.fail_marketplace_status_with(status, code);
        assert_eq!(
            upstream_client(&paykit)
                .marketplace_payment_status(SELLER, STATUS_INVOICE, deadline, false)
                .await
                .0,
            PaykitStatusOutcome::Unavailable
        );
    }
}

#[tokio::test]
async fn upstream_lifecycle_uses_the_closed_four_command_contract() {
    let paykit = upstream_paykit().await;
    let client = upstream_client(&paykit);
    let order_id = uuid::Uuid::parse_str("8f3a91b2-1111-4111-8111-111111111111").unwrap();
    let prepared = client
        .create_payment_request(
            SELLER,
            "w3g1m3s5rbuyer1111111111111111111111111111111111111111",
            order_id,
            1,
            42_000,
            chrono::Utc::now() + chrono::Duration::hours(1),
            3_600,
        )
        .await
        .expect("prepare accepted");
    let PaykitPrepared::Upstream {
        invoice_id,
        total_sats,
        ..
    } = prepared
    else {
        panic!("upstream response stays typed upstream")
    };
    let prepare = &paykit.calls()[0];
    assert_eq!(prepare.path, "/marketplace/payment-requests/prepare");
    assert_eq!(prepare.body["amount_sats"], json!(42_000));
    assert_eq!(prepare.body["payment_window_seconds"], json!(3_600));
    assert_eq!(prepare.body["creator"], json!(format!("pubky{SELLER}")));
    assert_eq!(
        prepare.body["reader"],
        json!("pubkyw3g1m3s5rbuyer1111111111111111111111111111111111111111")
    );
    assert_eq!(
        prepare
            .body
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<std::collections::BTreeSet<_>>(),
        [
            "amount_sats",
            "creator",
            "description",
            "operation_id",
            "payment_window_seconds",
            "reader",
            "reference"
        ]
        .into_iter()
        .map(str::to_string)
        .collect()
    );
    assert_eq!(
        prepare.body["description"],
        json!("Pubky Shop order 8f3a91b2")
    );
    let reference = prepare.body["reference"].as_str().unwrap();
    assert_eq!(
        uuid::Uuid::parse_str(reference).unwrap().get_version_num(),
        4
    );
    assert_eq!(
        prepare.body["operation_id"],
        json!(format!("marketplace-payment:{reference}:1"))
    );

    let target = PaykitLifecycleTarget::Upstream {
        creator: SELLER.to_string(),
    };
    client
        .activate_payment_request(&target, invoice_id, total_sats, 99)
        .await
        .expect("activate accepted");
    let activate = &paykit.calls()[1];
    assert_eq!(activate.path, "/marketplace/payment-requests/activate");
    assert_eq!(
        activate.body,
        json!({"creator": format!("pubky{SELLER}"), "invoice_id": invoice_id, "total_sats": total_sats})
    );

    let resolved = client
        .resolve_payment_request(&target, invoice_id, "paid_manually", chrono::Utc::now())
        .await
        .expect("resolve accepted");
    assert_eq!(resolved.resolved.unwrap().outcome, "paid_manually");
    let resolve = &paykit.calls()[2];
    assert_eq!(resolve.path, "/marketplace/payment-requests/resolve");
    assert_eq!(
        resolve.body,
        json!({"creator": format!("pubky{SELLER}"), "invoice_id": invoice_id, "outcome": "paid_manually"})
    );

    let second = client
        .create_payment_request(
            SELLER,
            "w3g1m3s5rbuyer1111111111111111111111111111111111111111",
            order_id,
            2,
            42_000,
            chrono::Utc::now() + chrono::Duration::hours(1),
            3_600,
        )
        .await
        .expect("second prepare accepted");
    let PaykitPrepared::Upstream {
        invoice_id: second_invoice,
        ..
    } = second
    else {
        panic!("upstream response stays typed upstream")
    };
    assert_eq!(
        paykit.calls()[3].body["description"],
        json!("Pubky Shop order 8f3a91b2"),
        "new attempts use stable order id, not attempt reference"
    );
    client
        .void_payment_request(
            &target,
            second_invoice,
            "fork-only reason is not serialized",
        )
        .await
        .expect("void accepted");
    let void = &paykit.calls()[4];
    assert_eq!(void.path, "/marketplace/payment-requests/void");
    assert_eq!(
        void.body,
        json!({"creator": format!("pubky{SELLER}"), "invoice_id": second_invoice})
    );
    paykit.set_invoice_state(second_invoice, "active");
    client
        .cancel_payment_request(SELLER, second_invoice)
        .await
        .expect("cancel accepted");
    let cancel = &paykit.calls()[5];
    assert_eq!(cancel.path, "/marketplace/payment-requests/cancel");
    assert_eq!(cancel.body, void.body);
}

/// Only paykit-server's own answer counts as a withdrawal. Any other is
/// asked again.
#[tokio::test]
async fn a_cancel_needs_the_servers_whole_answer() {
    use marketplace_service::payments::PaykitCommandError;
    let invoice_id = uuid::Uuid::new_v4();
    let canceled_at = "2026-12-22T10:00:00Z";
    for (withdrawn, answer) in [
        (
            true,
            json!({ "invoice_id": invoice_id, "canceled_at": canceled_at }),
        ),
        (false, json!({ "invoice_id": invoice_id })),
        (
            false,
            json!({ "invoice_id": invoice_id, "canceled_at": "today" }),
        ),
        (
            false,
            json!({ "invoice_id": uuid::Uuid::new_v4(), "canceled_at": canceled_at }),
        ),
        (
            false,
            json!({ "invoice_id": invoice_id, "canceled_at": canceled_at, "state": "active" }),
        ),
    ] {
        let paykit = upstream_paykit().await;
        paykit.answer_cancels_with(answer.clone());
        let result = upstream_client(&paykit)
            .cancel_payment_request(SELLER, invoice_id)
            .await;
        if withdrawn {
            assert!(result.is_ok(), "{answer}: {result:?}");
        } else {
            assert!(
                matches!(result, Err(PaykitCommandError::Unavailable)),
                "{answer}: {result:?}"
            );
        }
    }
}

#[tokio::test]
async fn upstream_order_labels_vary_only_with_the_stable_order_id() {
    let paykit = upstream_paykit().await;
    let client = upstream_client(&paykit);
    let order_id = uuid::Uuid::parse_str("abcdef12-2222-4222-8222-222222222222").unwrap();

    client
        .create_payment_request(
            SELLER,
            "w3g1m3s5rbuyer1111111111111111111111111111111111111111",
            order_id,
            7,
            42_000,
            chrono::Utc::now() + chrono::Duration::hours(1),
            3_600,
        )
        .await
        .expect("prepare accepted");

    let prepare = &paykit.calls()[0];
    assert_eq!(
        prepare.body["description"],
        json!("Pubky Shop order abcdef12")
    );
    assert_eq!(prepare.body.as_object().unwrap().len(), 7);
}

#[tokio::test]
async fn durable_target_not_current_config_selects_lifecycle_signature_framing() {
    let upstream_server = upstream_paykit().await;
    let prepared = upstream_client(&upstream_server)
        .create_payment_request(
            SELLER,
            "w3g1m3s5rbuyer1111111111111111111111111111111111111111",
            uuid::Uuid::new_v4(),
            1,
            42_000,
            chrono::Utc::now() + chrono::Duration::hours(1),
            3_600,
        )
        .await
        .expect("upstream prepare accepted");
    let PaykitPrepared::Upstream {
        invoice_id,
        total_sats,
        ..
    } = prepared
    else {
        panic!("upstream response")
    };
    let rollback_client = PaykitClient::new(&upstream_server.base_url, TEST_PAYKIT_SIGNING_SEED)
        .expect("fork-configured client");
    let upstream_target = PaykitLifecycleTarget::Upstream {
        creator: SELLER.to_string(),
    };
    rollback_client
        .activate_payment_request(&upstream_target, invoice_id, total_sats, 1)
        .await
        .expect("durable upstream target keeps preimage signing after rollback");
    rollback_client
        .resolve_payment_request(
            &upstream_target,
            invoice_id,
            "paid_manually",
            chrono::Utc::now(),
        )
        .await
        .expect("durable upstream resolve keeps preimage signing");
    let prepared_to_void = upstream_client(&upstream_server)
        .create_payment_request(
            SELLER,
            "w3g1m3s5rbuyer1111111111111111111111111111111111111111",
            uuid::Uuid::new_v4(),
            1,
            42_000,
            chrono::Utc::now() + chrono::Duration::hours(1),
            3_600,
        )
        .await
        .expect("second upstream prepare accepted");
    let PaykitPrepared::Upstream {
        invoice_id: upstream_void_invoice,
        ..
    } = prepared_to_void
    else {
        panic!("upstream response")
    };
    let upstream_voided = rollback_client
        .void_payment_request(&upstream_target, upstream_void_invoice, "fork-only reason")
        .await
        .expect("durable upstream void keeps preimage signing after rollback");
    assert_eq!(upstream_voided.state, "voided");

    let fork_server = spawn_fake_paykit().await;
    let prepared = PaykitClient::new(&fork_server.base_url, TEST_PAYKIT_SIGNING_SEED)
        .expect("fork client")
        .create_payment_request(
            SELLER,
            "w3g1m3s5rbuyer1111111111111111111111111111111111111111",
            uuid::Uuid::new_v4(),
            1,
            42_000,
            chrono::Utc::now() + chrono::Duration::hours(1),
            3_600,
        )
        .await
        .expect("fork prepare accepted");
    let PaykitPrepared::Fork {
        invoice_id,
        stack_id,
        total_sats,
        ..
    } = prepared
    else {
        panic!("fork response")
    };
    assert!(
        !fork_server.calls()[0]
            .body
            .as_object()
            .unwrap()
            .contains_key("description"),
        "fork prepare body stays unchanged"
    );
    let cutover_client = PaykitClient::new(&fork_server.base_url, TEST_PAYKIT_SIGNING_SEED)
        .expect("client")
        .with_api(PaykitApi::Upstream);
    let fork_target = PaykitLifecycleTarget::Fork {
        endpoint: fork_server.base_url.clone(),
        stack_id,
    };
    cutover_client
        .activate_payment_request(&fork_target, invoice_id, total_sats, 1)
        .await
        .expect("durable fork target keeps body-only signing after cutover");
    let prepared_to_void = PaykitClient::new(&fork_server.base_url, TEST_PAYKIT_SIGNING_SEED)
        .expect("fork client")
        .create_payment_request(
            SELLER,
            "w3g1m3s5rbuyer1111111111111111111111111111111111111111",
            uuid::Uuid::new_v4(),
            1,
            42_000,
            chrono::Utc::now() + chrono::Duration::hours(1),
            3_600,
        )
        .await
        .expect("second fork prepare accepted");
    let PaykitPrepared::Fork {
        invoice_id: fork_void_invoice,
        stack_id: fork_void_stack_id,
        ..
    } = prepared_to_void
    else {
        panic!("fork response")
    };
    let fork_void_target = PaykitLifecycleTarget::Fork {
        endpoint: fork_server.base_url.clone(),
        stack_id: fork_void_stack_id,
    };
    let fork_voided = cutover_client
        .void_payment_request(&fork_void_target, fork_void_invoice, "order_cancelled")
        .await
        .expect("durable fork void keeps body-only signing after cutover");
    assert_eq!(fork_voided.state, "void_cancelled");
}

#[tokio::test]
async fn the_two_signature_schemes_do_not_verify_against_each_other() {
    let upstream_server = upstream_paykit().await;
    let fork_client = PaykitClient::new(&upstream_server.base_url, TEST_PAYKIT_SIGNING_SEED)
        .expect("paykit client");
    upstream_server.set_status(
        REFERENCE,
        json!({ "status": "undetected", "confirmations": 0, "amount_matched": false }),
    );
    assert_eq!(
        fork_client.payment_status(SELLER, REFERENCE).await,
        PaykitStatusOutcome::Unavailable,
        "a body-only signature is a 401 on upstream"
    );
    assert!(upstream_server.calls().is_empty());

    let fork_server = spawn_fake_paykit().await;
    fork_server.set_claimed(SELLER);
    let upstream_client = upstream_client(&fork_server);
    assert_eq!(
        upstream_client.seller_ready(SELLER).await,
        Err(PaykitRequestError::Unavailable),
        "a fork server verifies the bare body, so the preimage signature is a 401"
    );
    assert!(fork_server.calls().is_empty());
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn upstream_bind_persists_api_and_recovers_activation_after_config_rollback(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    enable_bitcoin_for_review(&app, &paykit, &seller).await;
    let order = create_sat_order(&app, &seller, &buyer).await;

    let (status, body) = send(
        app.router.clone(),
        "POST",
        &format!("/v0/orders/{}/payment-method", order.order_id),
        Some(&buyer.token),
        &json!({ "method": "bitcoin" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");

    let order_id = uuid::Uuid::parse_str(&order.order_id).expect("order id");
    let persisted: PersistedUpstreamBind = sqlx::query_as(
        "SELECT paykit_invoice_id, paykit_api, paykit_payment_reference, \
         paykit_operation_id, paykit_payment_window_seconds, paykit_asset, paykit_stack_id, \
         paykit_stack_endpoint, paykit_activation_state FROM orders WHERE id = $1",
    )
    .bind(order_id)
    .fetch_one(&pool)
    .await
    .expect("bound order");
    let invoice_id = persisted
        .paykit_invoice_id
        .expect("server-issued invoice persisted");
    assert_eq!(persisted.paykit_api.as_deref(), Some("upstream"));
    let support_reference = persisted
        .paykit_payment_reference
        .expect("support payment reference persisted");
    assert_eq!(
        persisted.paykit_operation_id.as_deref(),
        Some(format!("marketplace-payment:{support_reference}:1").as_str())
    );
    assert_eq!(
        persisted.paykit_payment_window_seconds,
        Some(i32::try_from(app.state.config.bitcoin_payment_window_seconds).unwrap())
    );
    assert_eq!(persisted.paykit_asset.as_deref(), Some("BTC"));
    assert_eq!(persisted.paykit_stack_id, None);
    assert_eq!(persisted.paykit_stack_endpoint, None);
    assert_eq!(
        persisted.paykit_activation_state.as_deref(),
        Some("preparing")
    );

    let payload: Value = sqlx::query_scalar(
        "SELECT payload FROM outbox WHERE kind = 'paykit.activate' \
         AND payload->>'order_id' = $1",
    )
    .bind(order_id.to_string())
    .fetch_one(&pool)
    .await
    .expect("durable activation intent");
    assert_eq!(payload["paykit_api"], json!("upstream"));
    assert!(
        payload.get("creator").is_none(),
        "activation re-reads creator from the order"
    );
    assert!(payload.get("stack_id").is_none());
    assert!(payload.get("stack_endpoint").is_none());

    let rollback_client = PaykitClient::new(&paykit.base_url, TEST_PAYKIT_SIGNING_SEED)
        .expect("fork-configured replacement client");
    drain_outbox(&pool, Some(&rollback_client), app.clock.now(), 30)
        .await
        .expect("queued upstream activation drains after rollback");
    let (activation, paykit_expires_at, bitcoin_quote_expires_at): (
        Option<String>,
        Option<chrono::DateTime<chrono::Utc>>,
        Option<chrono::DateTime<chrono::Utc>>,
    ) = sqlx::query_as(
        "SELECT paykit_activation_state, paykit_expires_at, bitcoin_quote_expires_at \
         FROM orders WHERE id = $1",
    )
    .bind(order_id)
    .fetch_one(&pool)
    .await
    .expect("activation state and deadlines");
    assert_eq!(activation.as_deref(), Some("active"));
    assert!(paykit_expires_at.is_some());
    assert_eq!(
        bitcoin_quote_expires_at, None,
        "SAT orders remain quote-free when activation records a deadline"
    );
    assert_eq!(
        paykit.invoice(invoice_id).expect("upstream invoice").state,
        "active"
    );

    let event_id: uuid::Uuid =
        sqlx::query_scalar("SELECT id FROM events ORDER BY occurred_at DESC LIMIT 1")
            .fetch_one(&pool)
            .await
            .expect("bind event");
    let payment_id = uuid::Uuid::parse_str(&order.payment_id).expect("payment id");
    let now = app.clock.now();
    sqlx::query(
        "INSERT INTO paykit_resolve_outbox (order_id, payment_id, event_id, invoice_id, \
         resolution, resolved_at, paykit_api, creator_pubky, stack_id, stack_endpoint, \
         next_attempt_at, delivery_deadline, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, 'paid_manually', $5, 'upstream', $6, NULL, NULL, \
         $5, $7, $5, $5)",
    )
    .bind(order_id)
    .bind(payment_id)
    .bind(event_id)
    .bind(invoice_id)
    .bind(now)
    .bind(&seller.pubky)
    .bind(now + chrono::Duration::hours(1))
    .execute(&pool)
    .await
    .expect("migration accepts upstream resolve target without fork pins");
    assert_eq!(
        deliver_due_resolve_rows(&app.state, &rollback_client, now, 30)
            .await
            .expect("durable upstream resolve drains after rollback"),
        1
    );
    let delivery_state: String =
        sqlx::query_scalar("SELECT delivery_state FROM paykit_resolve_outbox WHERE order_id = $1")
            .bind(order_id)
            .fetch_one(&pool)
            .await
            .expect("resolve row");
    assert_eq!(delivery_state, "delivered");
    assert_eq!(
        paykit.resolution(invoice_id).map(|value| value.0),
        Some("paid_manually".to_string())
    );
}

async fn bind_upstream_order(
    app: &TestApp,
    paykit: &FakePaykit,
) -> (TestActor, TestActor, uuid::Uuid, uuid::Uuid) {
    let seller = new_actor(app).await;
    let buyer = new_actor(app).await;
    enable_bitcoin_for_review(app, paykit, &seller).await;
    let order = create_sat_order(app, &seller, &buyer).await;
    let order_id = uuid::Uuid::parse_str(&order.order_id).expect("order id");
    let (status, body) = send(
        app.router.clone(),
        "POST",
        &format!("/v0/orders/{order_id}/payment-method"),
        Some(&buyer.token),
        &json!({"method":"bitcoin"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");
    let invoice_id = sqlx::query_scalar("SELECT paykit_invoice_id FROM orders WHERE id = $1")
        .bind(order_id)
        .fetch_one(&app.pool)
        .await
        .expect("invoice id");
    (seller, buyer, order_id, invoice_id)
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn upstream_invoice_active_void_retracks_through_later_status(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let (seller, _buyer, order_id, invoice_id) = bind_upstream_order(&app, &paykit).await;
    let hold_expires_at: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT hold_expires_at FROM orders WHERE id = $1")
            .bind(order_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    let payment_deadline: chrono::DateTime<chrono::Utc> = paykit
        .invoice(invoice_id)
        .expect("prepared invoice")
        .expires_at
        .parse()
        .expect("invoice deadline");

    // Upstream committed activation while Marketplace still sees preparing.
    // Void loses that race, so Marketplace restores live tracking rather
    // than expiring the order or fabricating a terminal result.
    paykit.set_invoice_state(invoice_id, "active");
    assert_eq!(
        expire_due_payment_windows(&app.state, hold_expires_at)
            .await
            .unwrap(),
        0
    );
    let tracking: (Option<String>, Option<String>, Option<String>) = sqlx::query_as(
        "SELECT paykit_activation_state, paykit_request_state, payment_method \
         FROM orders WHERE id = $1",
    )
    .bind(order_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        tracking,
        (
            Some("active".into()),
            Some("pending".into()),
            Some("bitcoin".into())
        )
    );

    let mut undetected = producer_status_fixture();
    undetected["invoice_id"] = json!(invoice_id);
    undetected["payment_deadline"] = json!(payment_deadline.to_rfc3339());
    undetected["bitcoin"] = Value::Null;
    undetected["payment_state"] = json!("undetected");
    undetected["outcome"] = Value::Null;
    undetected["resolved_at"] = Value::Null;
    paykit.set_marketplace_status(invoice_id, undetected);
    poll_now(&app, hold_expires_at + chrono::Duration::seconds(1)).await;
    let recovered_deadline: Option<chrono::DateTime<chrono::Utc>> =
        sqlx::query_scalar("SELECT paykit_expires_at FROM orders WHERE id = $1")
            .bind(order_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        recovered_deadline.map(|deadline| deadline.timestamp_micros()),
        Some(payment_deadline.timestamp_micros())
    );

    assert_eq!(
        expire_due_payment_windows(&app.state, hold_expires_at + chrono::Duration::seconds(2))
            .await
            .unwrap(),
        1
    );
    let expired: String = sqlx::query_scalar("SELECT state FROM payments WHERE order_id = $1")
        .bind(order_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(expired, "expired");
    sqlx::query(
        "UPDATE listings SET available_quantity = 0, reserved_quantity = 0, \
         sold_quantity = total_quantity, state = 'sold' WHERE aggregate_id = $1",
    )
    .bind(listing_aggregate(&seller.pubky))
    .execute(&pool)
    .await
    .unwrap();

    let mut confirmed = producer_status_fixture();
    confirmed["invoice_id"] = json!(invoice_id);
    confirmed["payment_deadline"] = json!(payment_deadline.to_rfc3339());
    confirmed["bitcoin"]["paid_on_time"] = json!(false);
    paykit.set_marketplace_status(invoice_id, confirmed);
    assert_eq!(
        poll_now(&app, hold_expires_at + chrono::Duration::seconds(62)).await,
        1
    );
    let (order_state, payment_state, review_reason): (String, String, Option<String>) =
        sqlx::query_as(
            "SELECT o.state, p.state, p.review_reason FROM orders o \
             JOIN payments p ON p.order_id = o.id WHERE o.id = $1",
        )
        .bind(order_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_ne!(order_state, "paid");
    assert_eq!(payment_state, "manual_review");
    assert_eq!(review_reason.as_deref(), Some("refund_required"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn released_upstream_lifecycle_error_is_review_not_fabricated_money(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let (_seller, _buyer, order_id, invoice_id) = bind_upstream_order(&app, &paykit).await;

    paykit.set_invoice_state(invoice_id, "active");
    paykit.fail_commands_with(409, "invoice_active");
    let client = app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref());
    drain_outbox(&pool, client, app.clock.now(), 30)
        .await
        .unwrap();
    paykit.clear_command_failure();

    let released_shape: (String, Option<String>, Option<String>) = sqlx::query_as(
        "SELECT paykit_api, stack_id, stack_endpoint FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(order_id)
    .bind(invoice_id)
    .fetch_one(&pool)
    .await
    .expect("released upstream attempt remains watched");
    assert_eq!(released_shape, ("upstream".into(), None, None));

    paykit.fail_marketplace_status_with(409, "invalid_conflict");
    poll_now(&app, app.clock.now()).await;

    let (state, reason, observation): (String, Option<String>, Option<Value>) = sqlx::query_as(
        "SELECT state, review_reason, observation FROM paykit_superseded_attempts \
             WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(order_id)
    .bind(invoice_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(state, "needs_review");
    assert_eq!(reason.as_deref(), Some("upstream_inconsistent"));
    let observation = observation.expect("lifecycle error details persisted");
    assert_eq!(observation["status"], "lifecycle_error");
    assert_eq!(observation["reason"], "invalid_conflict");
    assert!(observation.get("amount_matched").is_none());

    let payment: (String, Option<String>) =
        sqlx::query_as("SELECT state, review_reason FROM payments WHERE order_id = $1")
            .bind(order_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(payment, ("awaiting_entitlement".into(), None));
    assert!(resolve_needs_review(
        &pool,
        listed_entry(&pool, order_id, invoice_id).await,
        ReviewOutcome::Dismissed,
        "upstream lifecycle inspected; no money",
        "test-operator",
        app.clock.now(),
    )
    .await
    .expect("no-money lifecycle review can be dismissed"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn old_released_upstream_settlement_restores_exact_support_identity(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let (_seller, buyer, order_id, first_invoice) = bind_upstream_order(&app, &paykit).await;
    let first_identity = order_support_identity(&pool, order_id).await;
    assert!(
        sqlx::query("UPDATE orders SET paykit_api = 'fork' WHERE id = $1")
            .bind(order_id)
            .execute(&pool)
            .await
            .is_err(),
        "fork API cannot retain upstream support identity"
    );
    assert!(
        sqlx::query(
            "UPDATE orders SET paykit_payment_reference = NULL, paykit_operation_id = NULL, \
             paykit_payment_window_seconds = NULL, paykit_asset = NULL WHERE id = $1",
        )
        .bind(order_id)
        .execute(&pool)
        .await
        .is_err(),
        "upstream API cannot lose its support identity"
    );
    assert_eq!(
        order_support_identity(&pool, order_id).await,
        first_identity
    );

    paykit.set_invoice_state(first_invoice, "active");
    paykit.fail_commands_with(409, "invoice_active");
    let client = app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref());
    drain_outbox(&pool, client, app.clock.now(), 30)
        .await
        .unwrap();
    paykit.clear_command_failure();

    let (status, body) = send(
        app.router.clone(),
        "POST",
        &format!("/v0/orders/{order_id}/payment-method"),
        Some(&buyer.token),
        &json!({"method":"bitcoin"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "rebind failed: {body}");
    let second_invoice: uuid::Uuid =
        sqlx::query_scalar("SELECT paykit_invoice_id FROM orders WHERE id = $1")
            .bind(order_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    let second_identity = order_support_identity(&pool, order_id).await;
    assert_ne!(first_invoice, second_invoice);
    assert_ne!(first_identity, second_identity);

    let deadline: chrono::DateTime<chrono::Utc> = paykit
        .invoice(first_invoice)
        .expect("first upstream invoice")
        .expires_at
        .parse()
        .expect("first invoice deadline");
    let mut fixture = producer_status_fixture();
    fixture["invoice_id"] = json!(first_invoice);
    fixture["payment_deadline"] = json!(deadline.to_rfc3339());
    paykit.set_marketplace_status(first_invoice, fixture);
    poll_now(&app, app.clock.now()).await;

    assert_eq!(
        order_support_identity(&pool, order_id).await,
        first_identity
    );
    let restored: (String, Option<String>, Option<String>, uuid::Uuid) = sqlx::query_as(
        "SELECT paykit_api, paykit_stack_id, paykit_stack_endpoint, paykit_invoice_id \
         FROM orders WHERE id = $1",
    )
    .bind(order_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(restored, ("upstream".into(), None, None, first_invoice));

    let released_second: SupportIdentity = sqlx::query_as(
        "SELECT payment_reference, operation_id, payment_window_seconds, asset \
         FROM paykit_superseded_attempts WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(order_id)
    .bind(second_invoice)
    .fetch_one(&pool)
    .await
    .expect("second identity released intact");
    assert_eq!(released_second, second_identity);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn upstream_bind_holds_inventory_through_latest_activation_window(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let (_seller, _buyer, order_id, _invoice_id) = bind_upstream_order(&app, &paykit).await;
    let (prepare_expires_at, original_hold): (
        chrono::DateTime<chrono::Utc>,
        chrono::DateTime<chrono::Utc>,
    ) = sqlx::query_as(
        "SELECT paykit_prepare_expires_at, hold_expires_at FROM orders WHERE id = $1",
    )
    .bind(order_id)
    .fetch_one(&pool)
    .await
    .expect("fixed upstream hold");
    assert_eq!(
        original_hold,
        prepare_expires_at
            + chrono::Duration::seconds(
                app.state.config.bitcoin_payment_window_seconds
                    + marketplace_service::payment_methods::UPSTREAM_HOLD_CLOCK_SKEW_SECONDS,
            ),
        "prepare TTL + full activation-time window + bounded skew"
    );

    let client = app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref());
    drain_outbox(&pool, client, app.clock.now(), 30)
        .await
        .unwrap();
    let (after_activation_hold, payment_deadline): (
        chrono::DateTime<chrono::Utc>,
        chrono::DateTime<chrono::Utc>,
    ) = sqlx::query_as("SELECT hold_expires_at, paykit_expires_at FROM orders WHERE id = $1")
        .bind(order_id)
        .fetch_one(&pool)
        .await
        .expect("activated order");
    assert_eq!(
        after_activation_hold,
        payment_deadline
            + chrono::Duration::seconds(
                marketplace_service::payment_methods::UPSTREAM_HOLD_CLOCK_SKEW_SECONDS
            ),
        "activation shrinks the hold to the request's deadline + skew"
    );
    assert!(after_activation_hold < original_hold);
}

/// Activates an upstream order and returns its request deadline and hold.
async fn activate_upstream_order(
    app: &TestApp,
    order_id: uuid::Uuid,
) -> (chrono::DateTime<chrono::Utc>, chrono::DateTime<chrono::Utc>) {
    let client = app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref());
    drain_outbox(&app.pool, client, app.clock.now(), 30)
        .await
        .unwrap();
    sqlx::query_as("SELECT paykit_expires_at, hold_expires_at FROM orders WHERE id = $1")
        .bind(order_id)
        .fetch_one(&app.pool)
        .await
        .expect("activated order")
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn upstream_unpaid_order_releases_stock_when_its_request_expires(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let (_seller, _buyer, order_id, _invoice_id) = bind_upstream_order(&app, &paykit).await;
    let (deadline, hold) = activate_upstream_order(&app, order_id).await;
    assert_eq!(
        hold,
        deadline
            + chrono::Duration::seconds(
                marketplace_service::payment_methods::UPSTREAM_HOLD_CLOCK_SKEW_SECONDS
            )
    );

    assert_eq!(
        expire_due_payment_windows(&app.state, hold - chrono::Duration::seconds(1))
            .await
            .unwrap(),
        0,
        "the request is still payable inside the skew margin"
    );
    assert_eq!(
        expire_due_payment_windows(&app.state, hold).await.unwrap(),
        1,
        "the hold ends one skew margin after the request's deadline"
    );
    let (order_state, payment_state, stock_held): (String, String, bool) = sqlx::query_as(
        "SELECT o.state, p.state, o.stock_held FROM orders o \
         JOIN payments p ON p.order_id = o.id WHERE o.id = $1",
    )
    .bind(order_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(payment_state, "expired");
    assert_ne!(order_state, "pending_payment");
    assert!(!stock_held);
}

/// The buyer has not added the seller in their wallet yet: the order says so,
/// stays payable, and follows the request once it is delivered.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn upstream_request_waits_until_the_buyer_adds_the_seller(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let (_seller, buyer, order_id, invoice_id) = bind_upstream_order(&app, &paykit).await;
    let (deadline, _hold) = activate_upstream_order(&app, order_id).await;
    let mut status = producer_status_fixture();
    status["invoice_id"] = json!(invoice_id);
    status["payment_deadline"] = json!(deadline.to_rfc3339());
    status["payment_state"] = json!("undetected");
    status["bitcoin"] = Value::Null;
    status["outcome"] = Value::Null;
    status["resolved_at"] = Value::Null;

    for (minutes_left, reported, request_state, shown) in [
        (20, "pending", Value::Null, "pending"),
        (19, "waiting_for_buyer", Value::Null, "waiting_for_buyer"),
        (10, "delivered", json!("proposed"), "delivered"),
        (9, "waiting_for_buyer", Value::Null, "delivered"),
    ] {
        status["proposal_delivery_state"] = json!(reported);
        status["request_state"] = request_state;
        paykit.set_marketplace_status(invoice_id, status.clone());
        poll_now(&app, deadline - chrono::Duration::minutes(minutes_left)).await;
        let (code, order) = send(
            app.router.clone(),
            "GET",
            &format!("/v1/orders/{order_id}"),
            Some(&buyer.token),
            &Value::Null,
        )
        .await;
        assert_eq!(code, StatusCode::OK, "{order}");
        assert_eq!(order["paykit_delivery_state"], json!(shown), "{reported}");
        assert_eq!(order["state"], json!("pending_payment"), "{reported}");
    }
}

/// The request was canceled or rejected before anything was paid: the order
/// stays open with its item, and the buyer starts a new request.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn upstream_refused_request_gives_the_buyer_the_choice_back(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let order_facts = async |order_id: uuid::Uuid| {
        sqlx::query_as::<_, (String, Option<String>, Option<String>, bool)>(
            "SELECT state, payment_method, paykit_request_state, stock_held FROM orders \
             WHERE id = $1",
        )
        .bind(order_id)
        .fetch_one(&pool)
        .await
        .expect("order row")
    };
    let pending = "pending_payment".to_string();
    for (request_state, pays_again) in [("canceled", true), ("rejected", false)] {
        let (_seller, buyer, order_id, invoice_id) = bind_upstream_order(&app, &paykit).await;
        let (deadline, hold) = activate_upstream_order(&app, order_id).await;
        let mut status = producer_status_fixture();
        status["invoice_id"] = json!(invoice_id);
        status["payment_deadline"] = json!(deadline.to_rfc3339());
        status["request_state"] = json!(request_state);
        status["payment_state"] = json!("undetected");
        status["bitcoin"] = Value::Null;
        status["outcome"] = Value::Null;
        status["resolved_at"] = Value::Null;
        paykit.set_marketplace_status(invoice_id, status);
        assert_eq!(
            poll_now(&app, deadline - chrono::Duration::minutes(20)).await,
            1
        );
        assert_eq!(
            order_facts(order_id).await,
            (pending.clone(), None, None, true),
            "the item stays with the buyer"
        );

        if pays_again {
            let (code, body) = send(
                app.router.clone(),
                "POST",
                &format!("/v0/orders/{order_id}/payment-method"),
                Some(&buyer.token),
                &json!({"method":"bitcoin"}),
            )
            .await;
            assert_eq!(code, StatusCode::OK, "{body}");
            activate_upstream_order(&app, order_id).await;
            assert_eq!(
                order_facts(order_id).await,
                (
                    pending.clone(),
                    Some("bitcoin".to_string()),
                    Some("pending".to_string()),
                    true
                )
            );
            // Nothing goes out again under the canceled request's reference.
            let prepared: Vec<_> = paykit
                .calls()
                .into_iter()
                .filter(|call| call.path == "/marketplace/payment-requests/prepare")
                .map(|call| {
                    (
                        call.body["reference"].clone(),
                        call.body["operation_id"].clone(),
                    )
                })
                .collect();
            let attempt = |number| {
                let reference = upstream_attempt_reference(order_id, number);
                let operation_id = upstream_operation_id(&reference, number);
                (json!(reference), json!(operation_id))
            };
            assert_eq!(prepared, [attempt(1), attempt(2)]);
            assert_ne!(prepared[0].0, prepared[1].0);
        } else {
            expire_due_payment_windows(&app.state, hold)
                .await
                .expect("expiry runs");
            assert_eq!(
                order_facts(order_id).await,
                ("cancelled".to_string(), None, None, false),
                "without a new choice the order ends with its hold"
            );
        }
    }
}

/// The buyer has no wallet that takes payment requests: nothing is bound, and
/// the same order can be paid once they have one.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn upstream_buyer_without_a_wallet_is_told_to_connect_one(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    enable_bitcoin_for_review(&app, &paykit, &seller).await;
    let order = create_sat_order(&app, &seller, &buyer).await;
    let bind = async || {
        send(
            app.router.clone(),
            "POST",
            &format!("/v0/orders/{}/payment-method", order.order_id),
            Some(&buyer.token),
            &json!({"method":"bitcoin"}),
        )
        .await
    };

    paykit.fail_creation_with_status(409, "buyer_wallet_required");
    let (status, body) = bind().await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(
        body["error"]["reason"],
        json!("buyer_paykit_wallet_required")
    );
    let payment_method: Option<String> =
        sqlx::query_scalar("SELECT payment_method FROM orders WHERE id = $1")
            .bind(uuid::Uuid::parse_str(&order.order_id).expect("order id"))
            .fetch_one(&pool)
            .await
            .expect("order row");
    assert_eq!(payment_method, None, "nothing is bound");

    paykit.clear_creation_failure();
    let (status, body) = bind().await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_payment_seen_in_time_keeps_its_item_until_a_block_comes(pool: PgPool) {
    // The buyer pays in time, but the next block comes hours later: the item
    // stays reserved for them, and the block pays the order. What became of
    // the request changes nothing.
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    for request_state in ["accepted", "rejected", "canceled"] {
        let order = ActiveUpstreamOrder::new(&app, &paykit).await;
        let report = |mut report: Value| {
            report["request_state"] = json!(request_state);
            report
        };
        paykit.set_marketplace_status(order.invoice_id, report(order.seen()));
        poll_now(&app, order.deadline - chrono::Duration::seconds(1)).await;

        let no_block_yet = [
            order.unpaid_hold,
            order.bind_hold,
            order.deadline + chrono::Duration::hours(12),
            order.seen_hold() - chrono::Duration::minutes(1),
        ];
        for at in no_block_yet {
            poll_now(&app, at).await;
            assert_eq!(
                expire_due_payment_windows(&app.state, at).await.unwrap(),
                0,
                "{request_state}: an item whose payment is seen is not released at {at}"
            );
            assert_eq!(order.facts(&pool).await, unpaid_and_held());
            assert_eq!(
                order.hold(&pool).await,
                Some(order.seen_hold()),
                "{request_state}: the shown time does not move with a poll"
            );
        }

        paykit.set_marketplace_status(order.invoice_id, report(order.report("confirmed", 1, true)));
        let block = order.seen_hold() - chrono::Duration::seconds(1);
        assert_eq!(poll_now(&app, block).await, 1, "{request_state}");
        assert_eq!(
            order.facts(&pool).await,
            ("paid".into(), "confirmed".into(), (15, 0, 1)),
            "{request_state}"
        );
    }
}

/// A payment seen in time can still confirm after its order ended, until
/// Bitcoin nodes drop it. From then on nothing asks Paykit about it.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_ended_order_is_polled_until_its_seen_payment_is_dropped(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let second = chrono::Duration::seconds(1);
    for (before_the_end, expected) in [
        (second, ("paid".into(), "confirmed".into(), (15, 0, 1))),
        (
            chrono::Duration::zero(),
            ("cancelled".into(), "expired".into(), (16, 0, 0)),
        ),
    ] {
        let order = ActiveUpstreamOrder::new(&app, &paykit).await;
        paykit.set_marketplace_status(order.invoice_id, order.seen());
        poll_now(&app, order.deadline - second).await;
        assert_eq!(
            expire_due_payment_windows(&app.state, order.seen_hold())
                .await
                .unwrap(),
            1
        );

        paykit.set_marketplace_status(order.invoice_id, order.report("confirmed", 1, true));
        let at = order.deadline + chrono::Duration::days(14) - before_the_end;
        poll_now(&app, at).await;
        assert_eq!(order.facts(&pool).await, expected, "{before_the_end} left");
    }
}

/// The order is marked `detected` and keeps its item in one step: when one of
/// the two fails, the next poll does both.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_seen_payment_is_marked_and_its_item_kept_together(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let order = ActiveUpstreamOrder::new(&app, &paykit).await;
    paykit.set_marketplace_status(order.invoice_id, order.seen());
    fail_detected_hold_changes(&pool).await;
    poll_now(&app, order.deadline - chrono::Duration::minutes(1)).await;
    assert_eq!(
        order.request_state_and_hold(&pool).await,
        ("pending".into(), Some(order.unpaid_hold))
    );

    restore_detected_hold_changes(&pool).await;
    poll_now(&app, order.deadline - chrono::Duration::seconds(1)).await;
    assert_eq!(
        order.request_state_and_hold(&pool).await,
        ("detected".into(), Some(order.seen_hold()))
    );
}

/// Only an open payment keeps an item longer, and only an item the order holds.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_seen_payment_moves_no_hold_of_a_closed_payment_or_a_free_item(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    for change in [
        "UPDATE payments SET state = 'expired' WHERE order_id = $1",
        "UPDATE orders SET stock_held = false WHERE id = $1",
    ] {
        let order = ActiveUpstreamOrder::new(&app, &paykit).await;
        paykit.set_marketplace_status(order.invoice_id, order.report("detected", 0, false));
        poll_now(&app, order.deadline - chrono::Duration::minutes(1)).await;
        assert_eq!(order.hold(&pool).await, Some(order.bind_hold), "{change}");
        sqlx::query(change)
            .bind(order.order_id)
            .execute(&pool)
            .await
            .expect("change the order");

        paykit.set_marketplace_status(order.invoice_id, order.seen());
        poll_now(&app, order.deadline - chrono::Duration::seconds(1)).await;
        assert_eq!(order.hold(&pool).await, Some(order.bind_hold), "{change}");
    }
}

/// A payment that is closed before its first sighting marks the order and moves
/// no hold, also where the seller confirms payments.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_first_sighting_moves_no_hold_of_a_closed_payment(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    for seller_confirms in [false, true] {
        let order = ActiveUpstreamOrder::new(&app, &paykit).await;
        sqlx::query("UPDATE payments SET state = 'expired' WHERE order_id = $1")
            .bind(order.order_id)
            .execute(&pool)
            .await
            .expect("close the payment");
        sqlx::query("UPDATE orders SET seller_confirms_bitcoin = $2 WHERE id = $1")
            .bind(order.order_id)
            .bind(seller_confirms)
            .execute(&pool)
            .await
            .expect("choose who confirms");

        paykit.set_marketplace_status(order.invoice_id, order.seen());
        poll_now(&app, order.deadline - chrono::Duration::seconds(1)).await;
        assert_eq!(
            order.request_state_and_hold(&pool).await,
            ("detected".into(), Some(order.unpaid_hold)),
            "seller confirms {seller_confirms}"
        );
    }
}

/// An order names when Bitkit stops taking the approval of its request: a
/// minute before the deadline, or half the window of a short one. The window is
/// the one its own request was prepared with, whatever the setting is by then.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_order_names_when_its_approval_ends(pool: PgPool) {
    let (mut app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let mut orders = Vec::new();
    for (window, last) in [(1_800, 60), (90, 45)] {
        let mut config = (*app.state.config).clone();
        config.bitcoin_payment_window_seconds = window;
        app.state.config = std::sync::Arc::new(config);
        app.router = marketplace_service::http::build_router(app.state.clone());

        let (seller, buyer, order_id, _invoice_id) = bind_upstream_order(&app, &paykit).await;
        let prepared = paykit
            .calls()
            .into_iter()
            .rfind(|call| call.path == "/marketplace/payment-requests/prepare")
            .expect("prepare call");
        assert_eq!(prepared.body["payment_window_seconds"], json!(window));
        let order = read_order_view(&app, &buyer, order_id).await;
        assert_eq!(
            order["paykit_approval_expires_at"],
            Value::Null,
            "nothing to approve before the request is active"
        );
        let (deadline, _hold) = activate_upstream_order(&app, order_id).await;
        orders.push((
            seller,
            buyer,
            order_id,
            deadline - chrono::Duration::seconds(last),
        ));
    }
    for (seller, buyer, order_id, approval_end) in orders {
        let expected = json!(marketplace_service::clock::format_timestamp(approval_end));
        for reader in [buyer, seller] {
            let order = read_order_view(&app, &reader, order_id).await;
            assert_eq!(order["paykit_approval_expires_at"], expected);
        }
    }
}

async fn read_order_view(app: &TestApp, reader: &TestActor, order_id: uuid::Uuid) -> Value {
    let path = format!("/v1/orders/{order_id}");
    let (status, body) = send(
        app.router.clone(),
        "GET",
        &path,
        Some(&reader.token),
        &Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "order read failed: {body}");
    body
}

/// What upstream reports about the Bitcoin payment of an active request.
fn bitcoin_payment_report(
    invoice_id: uuid::Uuid,
    deadline: chrono::DateTime<chrono::Utc>,
    payment_state: &str,
    confirmations: u32,
    on_time_and_matched: bool,
) -> Value {
    let mut report = producer_status_fixture();
    report["invoice_id"] = json!(invoice_id);
    report["payment_deadline"] = json!(deadline.to_rfc3339());
    report["payment_state"] = json!(payment_state);
    report["bitcoin"]["confirmations"] = json!(confirmations);
    report["bitcoin"]["amount_matched"] = json!(on_time_and_matched);
    report["bitcoin"]["paid_on_time"] = json!(on_time_and_matched);
    report["outcome"] = Value::Null;
    report["resolved_at"] = Value::Null;
    report
}

/// What upstream reports about a payment of the right amount that it first saw
/// after the deadline, as when the buyer's wallet replaced one seen in time.
fn late_payment_report(
    invoice_id: uuid::Uuid,
    deadline: chrono::DateTime<chrono::Utc>,
    confirmations: u32,
) -> Value {
    let mut report = bitcoin_payment_report(invoice_id, deadline, "expired", confirmations, false);
    report["bitcoin"]["amount_matched"] = json!(true);
    report
}

/// An order whose request is active, with the times its hold can end at.
struct ActiveUpstreamOrder {
    order_id: uuid::Uuid,
    invoice_id: uuid::Uuid,
    listing: String,
    deadline: chrono::DateTime<chrono::Utc>,
    unpaid_hold: chrono::DateTime<chrono::Utc>,
    bind_hold: chrono::DateTime<chrono::Utc>,
}

impl ActiveUpstreamOrder {
    async fn new(app: &TestApp, paykit: &FakePaykit) -> Self {
        let (seller, _buyer, order_id, invoice_id) = bind_upstream_order(app, paykit).await;
        let bind_hold = sqlx::query_scalar("SELECT hold_expires_at FROM orders WHERE id = $1")
            .bind(order_id)
            .fetch_one(&app.pool)
            .await
            .expect("bind hold");
        let (deadline, unpaid_hold) = activate_upstream_order(app, order_id).await;
        Self {
            order_id,
            invoice_id,
            listing: format!("listing:{}_boots_01", seller.pubky),
            deadline,
            unpaid_hold,
            bind_hold,
        }
    }

    /// The end of the hold while Paykit sees the payment but no block has it.
    fn seen_hold(&self) -> chrono::DateTime<chrono::Utc> {
        self.deadline + chrono::Duration::hours(24)
    }

    fn report(&self, payment_state: &str, confirmations: u32, on_time_and_matched: bool) -> Value {
        bitcoin_payment_report(
            self.invoice_id,
            self.deadline,
            payment_state,
            confirmations,
            on_time_and_matched,
        )
    }

    /// Paykit sees an on-time payment of the right amount, in no block yet.
    fn seen(&self) -> Value {
        self.report("detected", 0, true)
    }

    fn late(&self, confirmations: u32) -> Value {
        late_payment_report(self.invoice_id, self.deadline, confirmations)
    }

    async fn hold(&self, pool: &PgPool) -> Option<chrono::DateTime<chrono::Utc>> {
        sqlx::query_scalar("SELECT hold_expires_at FROM orders WHERE id = $1")
            .bind(self.order_id)
            .fetch_one(pool)
            .await
            .expect("order hold")
    }

    async fn request_state_and_hold(
        &self,
        pool: &PgPool,
    ) -> (String, Option<chrono::DateTime<chrono::Utc>>) {
        sqlx::query_as("SELECT paykit_request_state, hold_expires_at FROM orders WHERE id = $1")
            .bind(self.order_id)
            .fetch_one(pool)
            .await
            .expect("request state and hold")
    }

    /// The order's state, its payment's state, and the listing's available,
    /// reserved, and sold units.
    async fn facts(&self, pool: &PgPool) -> (String, String, (i64, i64, i64)) {
        let (order_state, payment_state): (String, String) = sqlx::query_as(
            "SELECT o.state, p.state FROM orders o \
             JOIN payments p ON p.order_id = o.id WHERE o.id = $1",
        )
        .bind(self.order_id)
        .fetch_one(pool)
        .await
        .expect("order facts");
        let units = sqlx::query_as(
            "SELECT available_quantity, reserved_quantity, sold_quantity FROM listings \
             WHERE aggregate_id = $1",
        )
        .bind(&self.listing)
        .fetch_one(pool)
        .await
        .expect("listing units");
        (order_state, payment_state, units)
    }
}

fn unpaid_and_held() -> (String, String, (i64, i64, i64)) {
    (
        "pending_payment".into(),
        "awaiting_entitlement".into(),
        (15, 1, 0),
    )
}

/// A payment that is gone (dropped or replaced) reserves nothing: the item is
/// free again at the hold it had before, or at once when that has passed.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_item_is_free_again_once_its_seen_payment_is_gone(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let released = || ("cancelled".into(), "expired".into(), (16, 0, 0));

    // Gone before the request's deadline, back, and gone again after it.
    let order = ActiveUpstreamOrder::new(&app, &paykit).await;
    let second = chrono::Duration::seconds(1);
    let steps = [
        (
            order.seen(),
            order.deadline - second * 60,
            order.seen_hold(),
        ),
        (
            order.report("undetected", 0, false),
            order.deadline - second * 30,
            order.bind_hold,
        ),
        (order.seen(), order.deadline - second, order.seen_hold()),
        (
            order.report("expired", 0, false),
            order.bind_hold - second,
            order.bind_hold,
        ),
    ];
    for (report, at, hold) in steps {
        paykit.set_marketplace_status(order.invoice_id, report);
        poll_now(&app, at).await;
        assert_eq!(order.hold(&pool).await, Some(hold), "at {at}");
        assert_eq!(expire_due_payment_windows(&app.state, at).await.unwrap(), 0);
    }
    assert_eq!(order.facts(&pool).await, unpaid_and_held());
    assert_eq!(
        expire_due_payment_windows(&app.state, order.bind_hold)
            .await
            .unwrap(),
        1
    );
    assert_eq!(order.facts(&pool).await, released());

    // Gone when the hold it had before has passed.
    let order = ActiveUpstreamOrder::new(&app, &paykit).await;
    paykit.set_marketplace_status(order.invoice_id, order.seen());
    poll_now(&app, order.deadline - second).await;
    let later = order.bind_hold + chrono::Duration::hours(2);
    assert_eq!(
        expire_due_payment_windows(&app.state, later).await.unwrap(),
        0
    );
    paykit.set_marketplace_status(order.invoice_id, order.report("expired", 0, false));
    poll_now(&app, later).await;
    assert_eq!(
        expire_due_payment_windows(&app.state, later).await.unwrap(),
        1
    );
    assert_eq!(order.facts(&pool).await, released());
}

/// A payment of another amount cannot pay the order, so it reserves the item
/// no longer than before, also when it replaces one of the right amount.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_seen_payment_of_the_wrong_amount_keeps_only_the_bind_hold(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let order = ActiveUpstreamOrder::new(&app, &paykit).await;
    let second = chrono::Duration::seconds(1);
    let short = order.report("detected", 0, false);
    let steps = [
        (short.clone(), order.deadline - second * 90, order.bind_hold),
        (
            order.seen(),
            order.deadline - second * 60,
            order.seen_hold(),
        ),
        (short, order.deadline - second * 30, order.bind_hold),
    ];
    for (report, at, hold) in steps {
        paykit.set_marketplace_status(order.invoice_id, report);
        poll_now(&app, at).await;
        assert_eq!(order.hold(&pool).await, Some(hold), "at {at}");
    }
    assert_eq!(
        expire_due_payment_windows(&app.state, order.bind_hold)
            .await
            .unwrap(),
        1
    );
}

/// While Paykit cannot be reached its last report stands: the item is not
/// released early, and not held past the 24 hours either.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_unreachable_paykit_leaves_the_hold_of_a_seen_payment_alone(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let order = ActiveUpstreamOrder::new(&app, &paykit).await;
    paykit.set_marketplace_status(order.invoice_id, order.seen());
    poll_now(&app, order.deadline - chrono::Duration::seconds(1)).await;

    paykit.fail_marketplace_status_with(500, "internal_error");
    for at in [
        order.bind_hold,
        order.seen_hold() - chrono::Duration::seconds(1),
    ] {
        poll_now(&app, at).await;
        assert_eq!(order.hold(&pool).await, Some(order.seen_hold()));
        assert_eq!(expire_due_payment_windows(&app.state, at).await.unwrap(), 0);
        assert_eq!(order.facts(&pool).await, unpaid_and_held());
    }
    assert_eq!(
        expire_due_payment_windows(&app.state, order.seen_hold())
            .await
            .unwrap(),
        1
    );
}

/// 24 hours after the deadline the item is free although the payment is still
/// seen. The poll goes on, so a later block is not missed: it pays the order
/// while the item is unsold.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_payment_without_a_block_for_24_hours_frees_the_item_and_can_still_pay(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let order = ActiveUpstreamOrder::new(&app, &paykit).await;
    paykit.set_marketplace_status(order.invoice_id, order.seen());
    poll_now(&app, order.deadline - chrono::Duration::seconds(1)).await;

    let end = order.seen_hold();
    poll_now(&app, end).await;
    assert_eq!(
        expire_due_payment_windows(&app.state, end).await.unwrap(),
        1
    );
    let released = ("cancelled".into(), "expired".into(), (16, 0, 0));
    assert_eq!(order.facts(&pool).await, released);

    let later = end + chrono::Duration::hours(1);
    poll_now(&app, later).await;
    assert_eq!(order.facts(&pool).await, released);
    assert_eq!(order.hold(&pool).await, None);

    paykit.set_marketplace_status(order.invoice_id, order.report("confirmed", 1, true));
    assert_eq!(
        poll_now(&app, later + chrono::Duration::hours(1)).await,
        1,
        "the payment is still followed"
    );
    assert_eq!(
        order.facts(&pool).await,
        ("paid".into(), "confirmed".into(), (15, 0, 1))
    );
}

/// The report on an order that was paid from another wallet: the buyer never
/// answered the request in their Paykit app.
fn unanswered(mut report: Value, request_state: &str) -> Value {
    report["request_state"] = json!(request_state);
    report
}

/// A payment from another wallet, seen in time, is not late because its
/// request can no longer be accepted. The item stays reserved, nothing is paid
/// before Paykit accepts the request, and the first block pays the order.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_payment_from_another_wallet_waits_for_a_late_block_and_then_pays_the_order(
    pool: PgPool,
) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let order = ActiveUpstreamOrder::new(&app, &paykit).await;
    let second = chrono::Duration::seconds(1);
    let reports = [
        ("proposed", order.deadline - second * 90),
        ("proposal_expired", order.deadline - second * 58),
        ("proposal_expired", order.deadline),
        ("proposal_expired", order.unpaid_hold),
        ("proposal_expired", order.bind_hold),
        ("proposal_expired", order.seen_hold() - second * 60),
    ];
    for (request_state, at) in reports {
        paykit.set_marketplace_status(order.invoice_id, unanswered(order.seen(), request_state));
        assert_eq!(poll_now(&app, at).await, 0, "{request_state} at {at}");
        assert_eq!(
            expire_due_payment_windows(&app.state, at).await.unwrap(),
            0,
            "{request_state} at {at}"
        );
        assert_eq!(order.facts(&pool).await, unpaid_and_held());
        assert_eq!(order.hold(&pool).await, Some(order.seen_hold()));
    }

    // Paykit accepts the request itself with the first confirmation.
    paykit.set_marketplace_status(order.invoice_id, order.report("confirmed", 1, true));
    assert_eq!(poll_now(&app, order.seen_hold() - second).await, 1);
    assert_eq!(
        order.facts(&pool).await,
        ("paid".into(), "confirmed".into(), (15, 0, 1))
    );
}

/// A payment from another wallet that disappears, or that no block takes for
/// 24 hours, ends like any other seen payment.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_payment_from_another_wallet_that_never_confirms_frees_the_item(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let second = chrono::Duration::seconds(1);
    let released = || ("cancelled".into(), "expired".into(), (16, 0, 0));

    let gone = ActiveUpstreamOrder::new(&app, &paykit).await;
    let seen = unanswered(gone.seen(), "proposal_expired");
    paykit.set_marketplace_status(gone.invoice_id, seen);
    poll_now(&app, gone.deadline - second * 58).await;
    assert_eq!(gone.hold(&pool).await, Some(gone.seen_hold()));
    let nothing = unanswered(gone.report("expired", 0, false), "proposal_expired");
    paykit.set_marketplace_status(gone.invoice_id, nothing);
    poll_now(&app, gone.deadline + second).await;
    assert_eq!(gone.hold(&pool).await, Some(gone.bind_hold));
    assert_eq!(gone.facts(&pool).await, unpaid_and_held());
    assert_eq!(
        expire_due_payment_windows(&app.state, gone.bind_hold)
            .await
            .unwrap(),
        1
    );
    assert_eq!(gone.facts(&pool).await, released());

    let stuck = ActiveUpstreamOrder::new(&app, &paykit).await;
    let seen = unanswered(stuck.seen(), "proposal_expired");
    paykit.set_marketplace_status(stuck.invoice_id, seen);
    poll_now(&app, stuck.deadline - second * 58).await;
    let end = stuck.seen_hold();
    assert_eq!(poll_now(&app, end).await, 0);
    assert_eq!(
        expire_due_payment_windows(&app.state, end).await.unwrap(),
        1
    );
    assert_eq!(poll_now(&app, end + second * 60).await, 0);
    assert_eq!(stuck.facts(&pool).await, released());
}

/// Where the seller confirms payments, a payment from another wallet reaches
/// them with its block, however late that comes. Until then its item is
/// reserved like any other seen payment's.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_payment_from_another_wallet_reaches_the_seller_with_its_late_block(pool: PgPool) {
    let mut config = marketplace_service::config::Config::for_tests();
    config.payment_confirmation = marketplace_service::config::PaymentConfirmation::Seller;
    let (app, paykit) =
        test_app_with_paykit_api_config(pool.clone(), config, PaykitApi::Upstream).await;
    let order = ActiveUpstreamOrder::new(&app, &paykit).await;
    let second = chrono::Duration::seconds(1);
    let request_state = || async {
        sqlx::query_scalar::<_, String>("SELECT paykit_request_state FROM orders WHERE id = $1")
            .bind(order.order_id)
            .fetch_one(&pool)
            .await
            .unwrap()
    };
    let seen = unanswered(order.seen(), "proposal_expired");
    let steps = [
        (
            seen.clone(),
            order.deadline - second * 58,
            order.seen_hold(),
        ),
        (
            unanswered(order.report("expired", 0, false), "proposal_expired"),
            order.deadline - second * 30,
            order.bind_hold,
        ),
        (seen.clone(), order.deadline, order.seen_hold()),
        (seen, order.bind_hold, order.seen_hold()),
    ];
    for (report, at, hold) in steps {
        paykit.set_marketplace_status(order.invoice_id, report);
        assert_eq!(poll_now(&app, at).await, 0, "at {at}");
        assert_eq!(expire_due_payment_windows(&app.state, at).await.unwrap(), 0);
        assert_eq!(order.hold(&pool).await, Some(hold), "at {at}");
        assert_eq!(request_state().await, "detected");
        assert_eq!(order.facts(&pool).await, unpaid_and_held());
    }

    paykit.set_marketplace_status(order.invoice_id, order.report("confirmed", 1, true));
    let block = order.bind_hold + chrono::Duration::hours(1);
    poll_now(&app, block).await;
    assert_eq!(request_state().await, "awaiting_seller_confirmation");
    assert_eq!(order.facts(&pool).await, unpaid_and_held());
}

/// A payment replaced after the deadline is late, but in no block yet it is
/// only seen: the item is held no longer than before, nothing is paid and
/// nothing goes to review. Its block pays the order while the item is unsold.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_late_replacement_ends_the_longer_hold_and_pays_only_with_its_block(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let order = ActiveUpstreamOrder::new(&app, &paykit).await;
    paykit.set_marketplace_status(order.invoice_id, order.seen());
    poll_now(&app, order.deadline - chrono::Duration::seconds(1)).await;
    assert_eq!(order.hold(&pool).await, Some(order.seen_hold()));

    paykit.set_marketplace_status(order.invoice_id, order.late(0));
    let later = order.bind_hold + chrono::Duration::hours(2);
    assert_eq!(poll_now(&app, later).await, 0);
    assert_eq!(order.facts(&pool).await, unpaid_and_held());
    assert_eq!(order.hold(&pool).await, Some(order.bind_hold));
    assert_eq!(
        expire_due_payment_windows(&app.state, later).await.unwrap(),
        1
    );
    let released = ("cancelled".into(), "expired".into(), (16, 0, 0));
    assert_eq!(order.facts(&pool).await, released);

    let later = later + chrono::Duration::hours(1);
    assert_eq!(poll_now(&app, later).await, 0);
    assert_eq!(order.facts(&pool).await, released);

    paykit.set_marketplace_status(order.invoice_id, order.late(1));
    assert_eq!(
        poll_now(&app, later + chrono::Duration::hours(1)).await,
        1,
        "the payment is still followed"
    );
    assert_eq!(
        order.facts(&pool).await,
        ("paid".into(), "confirmed".into(), (15, 0, 1))
    );
}

/// A late payment in no block yet keeps the item no longer than without it. Its
/// block still pays the order while the item is unsold.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_late_payment_in_no_block_reserves_nothing(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let order = ActiveUpstreamOrder::new(&app, &paykit).await;
    paykit.set_marketplace_status(order.invoice_id, order.late(0));
    let seen = order.deadline + chrono::Duration::seconds(1);
    assert_eq!(poll_now(&app, seen).await, 0);
    assert_eq!(order.facts(&pool).await, unpaid_and_held());
    assert_eq!(
        order.request_state_and_hold(&pool).await,
        ("detected".into(), Some(order.unpaid_hold))
    );
    assert_eq!(
        expire_due_payment_windows(&app.state, order.unpaid_hold)
            .await
            .unwrap(),
        1
    );

    paykit.set_marketplace_status(order.invoice_id, order.late(1));
    let block = order.bind_hold + chrono::Duration::hours(1);
    assert_eq!(poll_now(&app, block).await, 1);
    assert_eq!(
        order.facts(&pool).await,
        ("paid".into(), "confirmed".into(), (15, 0, 1))
    );
}

/// An order that expired unpaid is not paid by a payment that no block has
/// included. It is followed past the 24 hours an unpaid order is polled for.
/// Its block pays the order while the item is unsold, and otherwise the money
/// is the seller's to refund.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_late_payment_for_an_expired_order_counts_only_with_its_block(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    for (sold_out, units, expected, review_reason) in [
        (
            false,
            (16, 0, 0),
            ("paid".into(), "confirmed".into(), (15, 0, 1)),
            None,
        ),
        (
            true,
            (0, 0, 16),
            ("cancelled".into(), "manual_review".into(), (0, 0, 16)),
            Some("refund_required"),
        ),
    ] {
        let order = ActiveUpstreamOrder::new(&app, &paykit).await;
        assert_eq!(
            expire_due_payment_windows(&app.state, order.unpaid_hold)
                .await
                .unwrap(),
            1
        );
        if sold_out {
            sqlx::query(
                "UPDATE listings SET state = 'sold', available_quantity = 0, sold_quantity = 16 \
                 WHERE aggregate_id = $1",
            )
            .bind(&order.listing)
            .execute(&pool)
            .await
            .unwrap();
        }
        let ended = ("cancelled".into(), "expired".into(), units);
        assert_eq!(order.facts(&pool).await, ended);

        paykit.set_marketplace_status(order.invoice_id, order.late(0));
        let first_seen = order.deadline + chrono::Duration::hours(1);
        for at in [first_seen, first_seen + chrono::Duration::hours(36)] {
            assert_eq!(poll_now(&app, at).await, 0, "sold out: {sold_out}");
            assert_eq!(order.facts(&pool).await, ended, "sold out: {sold_out}");
        }

        paykit.set_marketplace_status(order.invoice_id, order.late(1));
        let block = first_seen + chrono::Duration::hours(37);
        assert_eq!(poll_now(&app, block).await, 1, "sold out: {sold_out}");
        assert_eq!(order.facts(&pool).await, expected, "sold out: {sold_out}");
        let reason: Option<String> =
            sqlx::query_scalar("SELECT review_reason FROM payments WHERE order_id = $1")
                .bind(order.order_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(reason.as_deref(), review_reason);
    }
}

/// A payment that is in no block yet is not sent to review because its request
/// was not accepted by the deadline.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_seen_payment_of_an_open_request_is_not_reviewed_at_the_deadline(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let order = ActiveUpstreamOrder::new(&app, &paykit).await;
    let mut proposed = order.seen();
    proposed["request_state"] = json!("proposed");
    paykit.set_marketplace_status(order.invoice_id, proposed);
    for at in [order.deadline, order.unpaid_hold] {
        assert_eq!(poll_now(&app, at).await, 0);
        assert_eq!(expire_due_payment_windows(&app.state, at).await.unwrap(), 0);
        assert_eq!(order.facts(&pool).await, unpaid_and_held(), "at {at}");
    }
}

/// An open order whose request was released before its activation answered.
/// Paykit activated it. Returns the order, the invoice and its deadline.
async fn released_request(
    app: &TestApp,
    paykit: &FakePaykit,
) -> (uuid::Uuid, uuid::Uuid, chrono::DateTime<chrono::Utc>) {
    let (_seller, _buyer, order_id, invoice_id) = bind_upstream_order(app, paykit).await;
    paykit.set_invoice_state(invoice_id, "active");
    paykit.fail_commands_with(409, "invoice_active");
    let client = app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref());
    drain_outbox(&app.pool, client, app.clock.now(), 30)
        .await
        .unwrap();
    paykit.clear_command_failure();
    let deadline: chrono::DateTime<chrono::Utc> = paykit
        .invoice(invoice_id)
        .expect("released invoice")
        .expires_at
        .parse()
        .expect("invoice deadline");
    (order_id, invoice_id, deadline)
}

/// The released request's state, whether a payment was seen on it, and the
/// states of its order and payment.
async fn released_request_states(
    pool: &PgPool,
    order_id: uuid::Uuid,
    invoice_id: uuid::Uuid,
) -> (String, bool, String, String) {
    sqlx::query_as(
        "SELECT h.state, h.detected_at IS NOT NULL, o.state, p.state \
         FROM paykit_superseded_attempts h JOIN orders o ON o.id = h.order_id \
         JOIN payments p ON p.order_id = o.id WHERE h.order_id = $1 AND h.invoice_id = $2",
    )
    .bind(order_id)
    .bind(invoice_id)
    .fetch_one(pool)
    .await
    .unwrap()
}

/// A payment on a released request waits for its block as well, whatever its
/// request's state and however late it is: the attempt stays watched, and only
/// the block pays the order.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_payment_on_a_released_request_waits_for_its_block(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let (order_id, invoice_id, deadline) = released_request(&app, &paykit).await;
    let states = || released_request_states(&pool, order_id, invoice_id);

    let on_time = |request_state| {
        let mut report = bitcoin_payment_report(invoice_id, deadline, "detected", 0, true);
        report["request_state"] = json!(request_state);
        report
    };
    let mut at = deadline;
    for report in [
        on_time("proposed"),
        on_time("proposal_expired"),
        on_time("rejected"),
        late_payment_report(invoice_id, deadline, 0),
    ] {
        at += chrono::Duration::hours(2);
        paykit.set_marketplace_status(invoice_id, report.clone());
        poll_now(&app, at).await;
        let (attempt, detected, order, payment) = states().await;
        assert_eq!((attempt.as_str(), detected), ("watching", true), "{report}");
        assert_eq!(
            (order.as_str(), payment.as_str()),
            ("pending_payment", "awaiting_entitlement"),
            "{report}"
        );
    }

    paykit.set_marketplace_status(invoice_id, late_payment_report(invoice_id, deadline, 1));
    poll_now(&app, at + chrono::Duration::hours(2)).await;
    let (attempt, _, order, payment) = states().await;
    assert_eq!(attempt, "late_money");
    assert_eq!((order.as_str(), payment.as_str()), ("paid", "confirmed"));
}

/// The request was canceled with its order, so a payment on time still waits
/// for its block.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_payment_on_a_released_request_of_a_cancelled_order_waits_for_its_block(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let (order_id, invoice_id, deadline) = released_request(&app, &paykit).await;
    sqlx::query("UPDATE orders SET state = 'cancelled' WHERE id = $1")
        .bind(order_id)
        .execute(&pool)
        .await
        .unwrap();
    for (hours, payment_state, confirmations, attempt, order) in [
        (2, "detected", 0, "watching", "cancelled"),
        (4, "confirmed", 1, "late_money", "paid"),
    ] {
        let mut report =
            bitcoin_payment_report(invoice_id, deadline, payment_state, confirmations, true);
        report["request_state"] = json!("canceled");
        paykit.set_marketplace_status(invoice_id, report);
        poll_now(&app, deadline + chrono::Duration::hours(hours)).await;
        let states = released_request_states(&pool, order_id, invoice_id).await;
        assert_eq!(
            (states.0.as_str(), states.1, states.2.as_str()),
            (attempt, true, order),
            "{confirmations} confirmations"
        );
    }
}

/// An auction winner's item is held by the reservation, so that one follows
/// the seen payment too.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_payment_seen_in_time_keeps_an_auction_winners_reservation(pool: PgPool) {
    let block = |invoice, deadline| bitcoin_payment_report(invoice, deadline, "confirmed", 1, true);
    auction_payment_seen_in_time(pool, block, ("paid", "confirmed", "converted")).await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_auction_winners_reservation_ends_once_its_seen_payment_is_gone(pool: PgPool) {
    let gone = |invoice, deadline| bitcoin_payment_report(invoice, deadline, "expired", 0, false);
    auction_payment_seen_in_time(pool, gone, ("cancelled", "expired", "expired")).await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_auction_winners_reservation_ends_with_a_late_replacement_in_no_block(pool: PgPool) {
    let replaced = |invoice, deadline| late_payment_report(invoice, deadline, 0);
    auction_payment_seen_in_time(pool, replaced, ("cancelled", "expired", "expired")).await;
}

/// Late money that finds the winner's reservation still active waits for the
/// seller, as it does for an order that holds stock. It doesn't cost the
/// winner the item.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_late_block_during_an_auction_winners_longer_hold_waits_for_the_seller(pool: PgPool) {
    let late_block = |invoice, deadline| late_payment_report(invoice, deadline, 1);
    let held = ("pending_payment", "manual_review", "active");
    auction_payment_seen_in_time(pool, late_block, held).await;
}

/// An auction payment is seen in time, gone, and seen again, and `last_report`
/// comes two hours after the reservation's own end. Expects the order's, the
/// payment's and the reservation's state after the next sweep.
async fn auction_payment_seen_in_time(
    pool: PgPool,
    last_report: fn(uuid::Uuid, chrono::DateTime<chrono::Utc>) -> Value,
    expected: (&str, &str, &str),
) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let second = chrono::Duration::seconds(1);
    let (order_id, invoice_id, aggregate) = bind_upstream_auction_order(&app, &paykit).await;
    let (deadline, own_hold) = activate_upstream_order(&app, order_id).await;
    let holds = || async {
        sqlx::query_as::<
            _,
            (
                chrono::DateTime<chrono::Utc>,
                chrono::DateTime<chrono::Utc>,
                String,
            ),
        >(
            "SELECT o.hold_expires_at, r.expires_at, r.status FROM orders o \
             JOIN reservations r ON r.listing_aggregate_id = o.auction_aggregate_id \
             WHERE o.id = $1 AND r.listing_aggregate_id = $2",
        )
        .bind(order_id)
        .bind(&aggregate)
        .fetch_one(&pool)
        .await
        .expect("auction holds")
    };
    let own = holds().await;
    let own_end = own.1;
    assert_eq!(own, (own_hold, own_end, "active".to_string()));
    let seen_hold = deadline + chrono::Duration::hours(24);
    let seen = (seen_hold, seen_hold, "active".to_string());
    let report = |state, confirmations, good| {
        bitcoin_payment_report(invoice_id, deadline, state, confirmations, good)
    };

    for (body, at, expected) in [
        (report("detected", 0, true), deadline - second * 60, &seen),
        (report("undetected", 0, false), deadline - second * 30, &own),
        (report("detected", 0, true), deadline - second, &seen),
    ] {
        paykit.set_marketplace_status(invoice_id, body);
        poll_now(&app, at).await;
        assert_eq!(&holds().await, expected, "at {at}");
    }
    let later = own_end + chrono::Duration::hours(2);
    assert_eq!(expire_due_reservations(&pool, later).await.unwrap(), 0);
    assert_eq!(
        expire_due_payment_windows(&app.state, later).await.unwrap(),
        0
    );

    paykit.set_marketplace_status(invoice_id, last_report(invoice_id, deadline));
    poll_now(&app, later).await;
    expire_due_reservations(&pool, later).await.unwrap();
    expire_due_payment_windows(&app.state, later).await.unwrap();
    let states: (String, String, String) = sqlx::query_as(
        "SELECT o.state, p.state, r.status FROM orders o \
         JOIN payments p ON p.order_id = o.id \
         JOIN reservations r ON r.listing_aggregate_id = o.auction_aggregate_id \
         WHERE o.id = $1",
    )
    .bind(order_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        (states.0.as_str(), states.1.as_str(), states.2.as_str()),
        expected
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn upstream_bind_rejects_excessive_prepare_ttl_and_rolls_back_inventory(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    paykit.set_upstream_prepare_ttl_seconds(24 * 60 * 60);
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    enable_bitcoin_for_review(&app, &paykit, &seller).await;
    let order = create_sat_order(&app, &seller, &buyer).await;
    let order_id = uuid::Uuid::parse_str(&order.order_id).expect("order id");

    let (status, body) = send(
        app.router.clone(),
        "POST",
        &format!("/v0/orders/{order_id}/payment-method"),
        Some(&buyer.token),
        &json!({"method":"bitcoin"}),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "unexpected bind response: {body}"
    );
    assert_eq!(body["error"]["reason"], "paykit_expiry_inconsistent");

    let facts: RolledBackBind = sqlx::query_as(
        "SELECT o.state, o.payment_method, o.stock_held, o.hold_expires_at, \
         o.paykit_invoice_id, (SELECT count(*) FROM outbox b \
         WHERE b.kind = 'paykit.activate' AND b.payload->>'order_id' = o.id::text) \
         AS activation_intents \
         FROM orders o WHERE o.id = $1",
    )
    .bind(order_id)
    .fetch_one(&pool)
    .await
    .expect("rolled-back order");
    assert_eq!(facts.state, "pending_payment");
    assert_eq!(facts.payment_method, None);
    assert!(!facts.stock_held, "inventory hold rolled back");
    assert_eq!(facts.hold_expires_at, None);
    assert_eq!(facts.paykit_invoice_id, None);
    assert_eq!(facts.activation_intents, 0, "activation intent rolled back");

    let listing: (i64, i64, i64) = sqlx::query_as(
        "SELECT available_quantity, reserved_quantity, sold_quantity FROM listings \
         WHERE aggregate_id = $1",
    )
    .bind(format!("listing:{}_boots_01", seller.pubky))
    .fetch_one(&pool)
    .await
    .expect("listing inventory");
    assert_eq!(listing, (16, 0, 0), "inventory restored");

    let void_call = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if let Some(call) = paykit
                .calls()
                .into_iter()
                .find(|call| call.path == "/marketplace/payment-requests/void")
            {
                break call;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("courtesy void sent");
    let invoice_id = void_call.body["invoice_id"]
        .as_str()
        .expect("void invoice id")
        .parse()
        .expect("invoice uuid");
    assert_eq!(
        paykit.invoice(invoice_id).expect("prepared invoice").state,
        "voided"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn worker_lag_past_upstream_activation_cutoff_never_publishes(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let (_seller, _buyer, order_id, invoice_id) = bind_upstream_order(&app, &paykit).await;
    let (prepare_expires_at, hold_expires_at): (
        chrono::DateTime<chrono::Utc>,
        chrono::DateTime<chrono::Utc>,
    ) = sqlx::query_as(
        "SELECT paykit_prepare_expires_at, hold_expires_at FROM orders WHERE id = $1",
    )
    .bind(order_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    let after_cutoff = prepare_expires_at
        - chrono::Duration::seconds(
            marketplace_service::payment_methods::UPSTREAM_HOLD_CLOCK_SKEW_SECONDS - 1,
        );
    assert!(
        after_cutoff < hold_expires_at,
        "guard precedes local hold expiry"
    );

    let client = app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref());
    drain_outbox(&pool, client, after_cutoff, 30).await.unwrap();
    assert!(
        paykit
            .calls()
            .iter()
            .all(|call| call.path != "/marketplace/payment-requests/activate"),
        "no signed activation left Marketplace"
    );
    let (activation, stock_held, hold, released): (
        Option<String>,
        bool,
        Option<chrono::DateTime<chrono::Utc>>,
        i64,
    ) = sqlx::query_as(
        "SELECT o.paykit_activation_state, o.stock_held, o.hold_expires_at, \
         (SELECT count(*) FROM paykit_superseded_attempts h \
          WHERE h.order_id = o.id AND h.invoice_id = $2) \
         FROM orders o WHERE o.id = $1",
    )
    .bind(order_id)
    .bind(invoice_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(activation.as_deref(), Some("voided"));
    assert!(!stock_held);
    assert_eq!(hold, None);
    assert_eq!(
        released, 1,
        "ambiguous/live-later attempt remains reconcilable"
    );
}

/// An auction winner's bind carries a sealed shipping address, which an
/// auction order cannot choose a payment method without.
fn auction_bind_body() -> serde_json::Value {
    json!({
        "method": "bitcoin",
        "delivery_address_envelope": {
            "key_id": TEST_DELIVERY_KEY_ID,
            "envelope": test_envelope(1),
        },
    })
}

/// Closes an auction for a fresh winner and binds bitcoin on upstream
/// Paykit. Returns the order id, invoice id, and auction aggregate id.
async fn bind_upstream_auction_order(
    app: &TestApp,
    paykit: &FakePaykit,
) -> (uuid::Uuid, uuid::Uuid, String) {
    let seller = new_actor(app).await;
    let winner = new_actor(app).await;
    let (order_id, aggregate) = auction_winning_order(app, &seller, &winner, 1).await;
    enable_bitcoin_for_review(app, paykit, &seller).await;
    let (status, body) = send(
        app.router.clone(),
        "POST",
        &format!("/v0/orders/{order_id}/payment-method"),
        Some(&winner.token),
        &auction_bind_body(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "auction bind failed: {body}");
    let order_id = uuid::Uuid::parse_str(&order_id).expect("order id");
    let (stock_held, invoice_id): (bool, uuid::Uuid) =
        sqlx::query_as("SELECT stock_held, paykit_invoice_id FROM orders WHERE id = $1")
            .bind(order_id)
            .fetch_one(&app.pool)
            .await
            .expect("bound auction order");
    assert!(
        !stock_held,
        "an auction order holds through its reservation, not a bind hold"
    );
    (order_id, invoice_id, aggregate)
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn upstream_auction_winner_activates_while_reservation_is_live(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let (order_id, invoice_id, _aggregate) = bind_upstream_auction_order(&app, &paykit).await;

    let client = app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref());
    drain_outbox(&pool, client, app.clock.now(), 30)
        .await
        .unwrap();
    assert!(
        paykit
            .calls()
            .iter()
            .any(|call| call.path == "/marketplace/payment-requests/activate"),
        "the winner's request was activated"
    );
    let (activation, method): (Option<String>, Option<String>) =
        sqlx::query_as("SELECT paykit_activation_state, payment_method FROM orders WHERE id = $1")
            .bind(order_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(activation.as_deref(), Some("active"));
    assert_eq!(method.as_deref(), Some("bitcoin"));
    assert_eq!(paykit.invoice(invoice_id).expect("invoice").state, "active");
}

/// The Shop shows an auction winner the activated request's deadline, which
/// is the wallet's own, so the order read must carry it once activated and
/// say nothing before (the hold is the reservation-based deadline then).
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn upstream_auction_order_reads_expose_the_activated_request_deadline(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let seller = new_actor(&app).await;
    let winner = new_actor(&app).await;
    let (order_id, _aggregate) = auction_winning_order(&app, &seller, &winner, 1).await;
    enable_bitcoin_for_review(&app, &paykit, &seller).await;
    let read = |token: String| {
        let router = app.router.clone();
        let path = format!("/v1/orders/{order_id}");
        async move {
            let (status, body) = send(router, "GET", &path, Some(&token), &Value::Null).await;
            assert_eq!(status, StatusCode::OK, "order read failed: {body}");
            body
        }
    };

    let (status, bound) = send(
        app.router.clone(),
        "POST",
        &format!("/v0/orders/{order_id}/payment-method"),
        Some(&winner.token),
        &auction_bind_body(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "auction bind failed: {bound}");
    assert_eq!(
        bound["order"]["paykit_activation_state"],
        json!("preparing")
    );
    assert_eq!(bound["order"]["paykit_expires_at"], Value::Null);
    let before = read(winner.token.clone()).await;
    assert_eq!(before["paykit_expires_at"], Value::Null);
    let reservation_hold = before["hold_expires_at"].clone();
    assert!(
        reservation_hold.is_string(),
        "the bind shows a hold deadline"
    );

    let client = app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref());
    drain_outbox(&pool, client, app.clock.now(), 30)
        .await
        .unwrap();
    let stored: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT paykit_expires_at FROM orders WHERE id = $1::uuid")
            .bind(&order_id)
            .fetch_one(&pool)
            .await
            .unwrap();

    for token in [winner.token.clone(), seller.token.clone()] {
        let after = read(token).await;
        assert_eq!(after["paykit_activation_state"], json!("active"));
        let shown = after["paykit_expires_at"]
            .as_str()
            .expect("the activated request deadline is projected");
        assert_eq!(
            chrono::DateTime::parse_from_rfc3339(shown)
                .expect("rfc3339 deadline")
                .timestamp(),
            stored.timestamp(),
            "the projection is the wallet's request deadline"
        );
        assert!(
            shown <= reservation_hold.as_str().expect("hold"),
            "the wallet deadline never outlasts the reservation-based hold"
        );
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn upstream_auction_winner_activation_refused_after_reservation_lapses(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let (order_id, _invoice_id, aggregate) = bind_upstream_auction_order(&app, &paykit).await;

    // Lapse the reservation well before the prepare cutoff, so only the
    // reservation check can refuse the activation.
    let now = app.clock.now();
    let reservation_expires_at = now + chrono::Duration::seconds(10);
    let drain_at = now + chrono::Duration::seconds(20);
    sqlx::query(
        "UPDATE reservations SET expires_at = $2 \
         WHERE listing_aggregate_id = $1 AND status = 'active'",
    )
    .bind(&aggregate)
    .bind(reservation_expires_at)
    .execute(&pool)
    .await
    .unwrap();
    let prepare_expires_at: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT paykit_prepare_expires_at FROM orders WHERE id = $1")
            .bind(order_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(
        drain_at
            < prepare_expires_at
                - chrono::Duration::seconds(
                    marketplace_service::payment_methods::UPSTREAM_HOLD_CLOCK_SKEW_SECONDS,
                ),
        "the drain precedes the activation cutoff"
    );

    let client = app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref());
    drain_outbox(&pool, client, drain_at, 30).await.unwrap();
    assert!(
        paykit
            .calls()
            .iter()
            .all(|call| call.path != "/marketplace/payment-requests/activate"),
        "no signed activation left Marketplace"
    );
    let activation: Option<String> =
        sqlx::query_scalar("SELECT paykit_activation_state FROM orders WHERE id = $1")
            .bind(order_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(activation.as_deref(), Some("voided"));
}

/// The staging rerun of Bitkit 2.6 RC (shop #123): a winner bound and
/// activated bitcoin, never paid, and the order sat in `pending_payment`
/// long after the reservation hold ended, because the held-window sweep
/// requires `stock_held` and an auction order never has it.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn upstream_auction_unpaid_order_cancels_once_the_reservation_lapses(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let (order_id, _invoice_id, aggregate) = bind_upstream_auction_order(&app, &paykit).await;
    let client = app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref());
    drain_outbox(&pool, client, app.clock.now(), 30)
        .await
        .unwrap();

    let reservation_expires_at: chrono::DateTime<chrono::Utc> = sqlx::query_scalar(
        "SELECT expires_at FROM reservations WHERE listing_aggregate_id = $1 AND status = 'active'",
    )
    .bind(&aggregate)
    .fetch_one(&pool)
    .await
    .unwrap();
    let order_and_payment = || async {
        sqlx::query_as::<_, (String, Option<String>, String)>(
            "SELECT o.state, o.cancellation_reason, p.state \
             FROM orders o JOIN payments p ON p.order_id = o.id WHERE o.id = $1",
        )
        .bind(order_id)
        .fetch_one(&pool)
        .await
        .unwrap()
    };
    let listing_quantities = || async {
        sqlx::query_as::<_, (i64, i64, i64)>(
            "SELECT available_quantity, reserved_quantity, sold_quantity \
             FROM listings WHERE aggregate_id = $1",
        )
        .bind(&aggregate)
        .fetch_one(&pool)
        .await
        .unwrap()
    };

    let before = reservation_expires_at - chrono::Duration::seconds(1);
    assert_eq!(
        marketplace_service::expiry::expire_due_reservations(&pool, before)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        expire_due_payment_windows(&app.state, before)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        order_and_payment().await,
        (
            "pending_payment".to_string(),
            None,
            "awaiting_entitlement".to_string()
        ),
        "a live reservation keeps the order payable"
    );
    assert_eq!(listing_quantities().await, (0, 1, 0));

    // The reservation lapses before the sweep reaches the order: no order
    // cancels while its reservation is merely due, only once it is expired.
    let after = reservation_expires_at + chrono::Duration::seconds(1);
    assert_eq!(
        expire_due_payment_windows(&app.state, after).await.unwrap(),
        0,
        "an active reservation is never treated as lapsed"
    );
    assert_eq!(
        marketplace_service::expiry::expire_due_reservations(&pool, after)
            .await
            .unwrap(),
        1
    );
    assert_eq!(listing_quantities().await, (1, 0, 0));

    assert_eq!(
        expire_due_payment_windows(&app.state, after).await.unwrap(),
        1
    );
    assert_eq!(
        order_and_payment().await,
        (
            "cancelled".to_string(),
            Some("payment window elapsed".to_string()),
            "expired".to_string()
        )
    );
    assert_eq!(
        listing_quantities().await,
        (1, 0, 0),
        "the unit returns once: the order sweep does not release it again"
    );
    let cancelled_events: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM events WHERE aggregate_id = $1 AND kind = 'order.cancelled'",
    )
    .bind(marketplace_domain::ids::order_aggregate_id(order_id))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(cancelled_events, 1);
    assert_eq!(
        expire_due_payment_windows(&app.state, after).await.unwrap(),
        0,
        "the sweep is idempotent"
    );
}

/// A winner whose bind was voided (activation refused after the hold) or who
/// never bound still has an open order after the reservation lapses: the
/// same sweep closes it.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn upstream_auction_order_without_a_bind_cancels_once_the_reservation_lapses(pool: PgPool) {
    let (app, _paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let seller = new_actor(&app).await;
    let winner = new_actor(&app).await;
    let (order_id, aggregate) = auction_winning_order(&app, &seller, &winner, 1).await;
    let order_id = uuid::Uuid::parse_str(&order_id).expect("order id");
    let reservation_expires_at: chrono::DateTime<chrono::Utc> = sqlx::query_scalar(
        "SELECT expires_at FROM reservations WHERE listing_aggregate_id = $1 AND status = 'active'",
    )
    .bind(&aggregate)
    .fetch_one(&pool)
    .await
    .unwrap();

    let after = reservation_expires_at + chrono::Duration::seconds(1);
    marketplace_service::expiry::expire_due_reservations(&pool, after)
        .await
        .unwrap();
    assert_eq!(
        expire_due_payment_windows(&app.state, after).await.unwrap(),
        1
    );
    let (state, reason): (String, Option<String>) =
        sqlx::query_as("SELECT state, cancellation_reason FROM orders WHERE id = $1")
            .bind(order_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(state, "cancelled");
    assert_eq!(reason.as_deref(), Some("payment window elapsed"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn upstream_auction_payment_window_is_capped_at_reservation_expiry(pool: PgPool) {
    use marketplace_service::payment_methods::{
        ACTIVATION_SLACK_SECONDS, MIN_PAYMENT_WINDOW_SECONDS, UPSTREAM_HOLD_CLOCK_SKEW_SECONDS,
    };
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let seller = new_actor(&app).await;
    let winner = new_actor(&app).await;
    let (order_id, aggregate) = auction_winning_order(&app, &seller, &winner, 1).await;
    enable_bitcoin_for_review(&app, &paykit, &seller).await;
    let set_reservation_expiry = |expires_at: chrono::DateTime<chrono::Utc>| {
        let pool = pool.clone();
        let aggregate = aggregate.clone();
        async move {
            sqlx::query(
                "UPDATE reservations SET expires_at = $2 \
                 WHERE listing_aggregate_id = $1 AND status = 'active'",
            )
            .bind(&aggregate)
            .bind(expires_at)
            .execute(&pool)
            .await
            .unwrap();
        }
    };
    let bind_path = format!("/v0/orders/{order_id}/payment-method");
    let bind_body = auction_bind_body();
    let bind = || {
        send(
            app.router.clone(),
            "POST",
            &bind_path,
            Some(&winner.token),
            &bind_body,
        )
    };
    // Postgres stores microseconds: truncate so the reservation expiry
    // read back at bind leaves exactly the intended whole-second window.
    let now = chrono::DateTime::from_timestamp_micros(app.clock.now().timestamp_micros())
        .expect("microsecond timestamp");
    app.clock.set(now);

    // Less than the minimum useful window left: refused before any prepare.
    set_reservation_expiry(
        now + chrono::Duration::seconds(
            MIN_PAYMENT_WINDOW_SECONDS
                + 2 * UPSTREAM_HOLD_CLOCK_SKEW_SECONDS
                + ACTIVATION_SLACK_SECONDS
                - 1,
        ),
    )
    .await;
    let (status, body) = bind().await;
    assert_eq!(status, StatusCode::CONFLICT, "short window bind: {body}");
    assert_eq!(body["error"]["reason"], "auction_payment_window_too_short");
    assert!(
        paykit
            .calls()
            .iter()
            .all(|call| call.path != "/marketplace/payment-requests/prepare"),
        "no request prepared"
    );

    // 20 minutes left, below the configured window: the window ends two
    // skew margins before the reservation, less the activation slack.
    let reservation_expires_at = now + chrono::Duration::seconds(1_200);
    set_reservation_expiry(reservation_expires_at).await;
    let expected_window = 1_200 - 2 * UPSTREAM_HOLD_CLOCK_SKEW_SECONDS - ACTIVATION_SLACK_SECONDS;
    assert!(expected_window < app.state.config.bitcoin_payment_window_seconds);
    let (status, body) = bind().await;
    assert_eq!(status, StatusCode::OK, "capped bind: {body}");
    let prepare = paykit
        .calls()
        .into_iter()
        .find(|call| call.path == "/marketplace/payment-requests/prepare")
        .expect("prepare call");
    assert_eq!(
        prepare.body["payment_window_seconds"],
        json!(expected_window)
    );
    let cap = reservation_expires_at - chrono::Duration::seconds(UPSTREAM_HOLD_CLOCK_SKEW_SECONDS);
    let (window, hold): (Option<i32>, Option<chrono::DateTime<chrono::Utc>>) = sqlx::query_as(
        "SELECT paykit_payment_window_seconds, hold_expires_at FROM orders WHERE id = $1::uuid",
    )
    .bind(&order_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(window.map(i64::from), Some(expected_window));
    assert!(
        hold.is_some_and(|hold| hold <= cap),
        "shown deadline within the reservation"
    );

    let client = app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref());
    drain_outbox(&pool, client, now, 30).await.unwrap();
    let (activation, deadline): (Option<String>, Option<chrono::DateTime<chrono::Utc>>) =
        sqlx::query_as(
            "SELECT paykit_activation_state, paykit_expires_at FROM orders WHERE id = $1::uuid",
        )
        .bind(&order_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(activation.as_deref(), Some("active"));
    assert!(
        deadline.is_some_and(|deadline| deadline <= cap),
        "the request cannot outlive the reservation"
    );
    assert!(
        deadline
            .zip(hold)
            .is_some_and(|(deadline, hold)| deadline <= hold),
        "the activated deadline fits the shown hold (no activation-bounds alert)"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn upstream_auction_activation_past_slack_voids_and_rebinds_with_less_time(pool: PgPool) {
    use marketplace_service::payment_methods::{
        ACTIVATION_SLACK_SECONDS, UPSTREAM_HOLD_CLOCK_SKEW_SECONDS,
    };
    // A prepare TTL that outlasts the late drain below, so only the
    // reservation bound can refuse it; the accepted maximum matches it.
    let mut config = marketplace_service::config::Config::for_tests();
    config.paykit_max_prepare_ttl_seconds = 1_200;
    let (app, paykit) =
        test_app_with_paykit_api_config(pool.clone(), config, PaykitApi::Upstream).await;
    paykit.set_upstream_prepare_ttl_seconds(1_200);
    // Postgres stores microseconds: truncate so windows are whole seconds.
    app.clock.set(
        chrono::DateTime::from_timestamp_micros(app.clock.now().timestamp_micros())
            .expect("microsecond timestamp"),
    );
    let seller = new_actor(&app).await;
    let winner = new_actor(&app).await;
    let (order_id, aggregate) = auction_winning_order(&app, &seller, &winner, 1).await;
    enable_bitcoin_for_review(&app, &paykit, &seller).await;
    let reservation_expires_at: chrono::DateTime<chrono::Utc> = sqlx::query_scalar(
        "SELECT expires_at FROM reservations WHERE listing_aggregate_id = $1 AND status = 'active'",
    )
    .bind(&aggregate)
    .fetch_one(&pool)
    .await
    .unwrap();
    let bind_path = format!("/v0/orders/{order_id}/payment-method");
    let bind_body = auction_bind_body();
    let windows = || {
        paykit
            .calls()
            .into_iter()
            .filter(|call| call.path == "/marketplace/payment-requests/prepare")
            .map(|call| {
                call.body["payment_window_seconds"]
                    .as_i64()
                    .expect("window")
            })
            .collect::<Vec<_>>()
    };
    let expected_window = |bind_at: chrono::DateTime<chrono::Utc>| {
        (reservation_expires_at - bind_at).num_seconds()
            - 2 * UPSTREAM_HOLD_CLOCK_SKEW_SECONDS
            - ACTIVATION_SLACK_SECONDS
    };

    let first_bind_at = app.clock.now();
    let (status, body) = send(
        app.router.clone(),
        "POST",
        &bind_path,
        Some(&winner.token),
        &bind_body,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "first bind: {body}");
    assert_eq!(windows(), vec![expected_window(first_bind_at)]);

    // The activation lands one second past the slack: refused, voided.
    let client = app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref());
    let late = first_bind_at + chrono::Duration::seconds(ACTIVATION_SLACK_SECONDS + 1);
    drain_outbox(&pool, client, late, 30).await.unwrap();
    assert!(
        paykit
            .calls()
            .iter()
            .all(|call| call.path != "/marketplace/payment-requests/activate"),
        "no signed activation left Marketplace"
    );
    let (activation, method): (Option<String>, Option<String>) = sqlx::query_as(
        "SELECT paykit_activation_state, payment_method FROM orders WHERE id = $1::uuid",
    )
    .bind(&order_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(activation.as_deref(), Some("voided"));
    assert_eq!(method, None);
    let reservation_status: String = sqlx::query_scalar(
        "SELECT status FROM reservations WHERE listing_aggregate_id = $1 AND buyer_pubky = $2",
    )
    .bind(&aggregate)
    .bind(&winner.pubky)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        reservation_status, "active",
        "the void keeps the reservation"
    );

    // The winner binds again with the time left: a smaller window.
    app.clock.set(late);
    let (status, body) = send(
        app.router.clone(),
        "POST",
        &bind_path,
        Some(&winner.token),
        &bind_body,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "second bind: {body}");
    let windows = windows();
    assert_eq!(windows.len(), 2);
    assert_eq!(windows[1], expected_window(late));
    assert!(windows[1] < windows[0]);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn upstream_auction_activation_retry_within_slack_activates(pool: PgPool) {
    use marketplace_service::payment_methods::{
        ACTIVATION_SLACK_SECONDS, UPSTREAM_HOLD_CLOCK_SKEW_SECONDS,
    };
    // A prepare TTL that outlasts the retry below, so only the
    // reservation bound can refuse it; the accepted maximum matches it.
    let mut config = marketplace_service::config::Config::for_tests();
    config.paykit_max_prepare_ttl_seconds = 1_200;
    let (app, paykit) =
        test_app_with_paykit_api_config(pool.clone(), config, PaykitApi::Upstream).await;
    paykit.set_upstream_prepare_ttl_seconds(1_200);
    // Postgres stores microseconds: truncate so windows are whole seconds.
    app.clock.set(
        chrono::DateTime::from_timestamp_micros(app.clock.now().timestamp_micros())
            .expect("microsecond timestamp"),
    );
    let (order_id, invoice_id, aggregate) = bind_upstream_auction_order(&app, &paykit).await;
    let first_bind_at = app.clock.now();
    let reservation_expires_at: chrono::DateTime<chrono::Utc> = sqlx::query_scalar(
        "SELECT expires_at FROM reservations WHERE listing_aggregate_id = $1 AND status = 'active'",
    )
    .bind(&aggregate)
    .fetch_one(&pool)
    .await
    .unwrap();
    let activates = || {
        paykit
            .calls()
            .iter()
            .filter(|call| call.path == "/marketplace/payment-requests/activate")
            .count()
    };
    let client = app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref());

    // The first activate fails transiently and leaves the bind standing.
    paykit.fail_commands_with(503, "unavailable");
    drain_outbox(&pool, client, first_bind_at, 30)
        .await
        .unwrap();
    paykit.clear_command_failure();
    assert_eq!(activates(), 1);
    let activation: Option<String> =
        sqlx::query_scalar("SELECT paykit_activation_state FROM orders WHERE id = $1")
            .bind(order_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_ne!(activation.as_deref(), Some("voided"));

    // The retry lands on the last second of the slack: it activates.
    let retry_at = first_bind_at + chrono::Duration::seconds(ACTIVATION_SLACK_SECONDS);
    drain_outbox(&pool, client, retry_at, 30).await.unwrap();
    assert_eq!(activates(), 2, "the retry reached Paykit");
    let (activation, method): (Option<String>, Option<String>) =
        sqlx::query_as("SELECT paykit_activation_state, payment_method FROM orders WHERE id = $1")
            .bind(order_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(activation.as_deref(), Some("active"));
    assert_eq!(method.as_deref(), Some("bitcoin"));
    let (deadline, hold): (
        Option<chrono::DateTime<chrono::Utc>>,
        Option<chrono::DateTime<chrono::Utc>>,
    ) = sqlx::query_as("SELECT paykit_expires_at, hold_expires_at FROM orders WHERE id = $1")
        .bind(order_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(paykit.invoice(invoice_id).expect("invoice").state, "active");
    let cap = reservation_expires_at - chrono::Duration::seconds(UPSTREAM_HOLD_CLOCK_SKEW_SECONDS);
    assert!(
        deadline.is_some_and(|deadline| deadline <= cap),
        "the request cannot outlive the reservation"
    );
    assert!(
        deadline
            .zip(hold)
            .is_some_and(|(deadline, hold)| deadline <= hold),
        "the activated deadline fits the shown hold (no activation-bounds alert)"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn upstream_hold_expiry_racing_activation_never_revives_inventory(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let (_seller, _buyer, order_id, _invoice_id) = bind_upstream_order(&app, &paykit).await;
    let hold_expires_at: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT hold_expires_at FROM orders WHERE id = $1")
            .bind(order_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    let client = app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref());

    let (delivery, expiry) = tokio::join!(
        drain_outbox(&pool, client, hold_expires_at, 30),
        expire_due_payment_windows(&app.state, hold_expires_at),
    );
    delivery.expect("activation-side race completes");
    expiry.expect("expiry-side race completes");
    assert!(
        paykit
            .calls()
            .iter()
            .all(|call| call.path != "/marketplace/payment-requests/activate"),
        "neither race arm publishes after hold expiry"
    );
    let (state, activation, stock_held, hold): (
        String,
        Option<String>,
        bool,
        Option<chrono::DateTime<chrono::Utc>>,
    ) = sqlx::query_as(
        "SELECT state, paykit_activation_state, stock_held, hold_expires_at \
         FROM orders WHERE id = $1",
    )
    .bind(order_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(!stock_held);
    assert_eq!(hold, None);
    assert!(matches!(activation.as_deref(), Some("voided")));
    assert!(matches!(state.as_str(), "pending_payment" | "cancelled"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn unavailable_activation_retry_never_extends_original_hold(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let (_seller, _buyer, order_id, invoice_id) = bind_upstream_order(&app, &paykit).await;
    let (prepare_expires_at, original_hold): (
        chrono::DateTime<chrono::Utc>,
        chrono::DateTime<chrono::Utc>,
    ) = sqlx::query_as(
        "SELECT paykit_prepare_expires_at, hold_expires_at FROM orders WHERE id = $1",
    )
    .bind(order_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    paykit.fail_commands_with(503, "unavailable");
    let client = app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref());
    drain_outbox(&pool, client, app.clock.now(), 30)
        .await
        .unwrap();
    let (after_failure_hold, attempt): (chrono::DateTime<chrono::Utc>, i64) = sqlx::query_as(
        "SELECT o.hold_expires_at, (b.payload->>'activation_attempt')::bigint \
         FROM orders o JOIN outbox b ON b.payload->>'order_id' = o.id::text \
         WHERE o.id = $1 AND b.kind = 'paykit.activate'",
    )
    .bind(order_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(attempt, 1);
    assert_eq!(after_failure_hold, original_hold);

    let after_cutoff = prepare_expires_at
        - chrono::Duration::seconds(
            marketplace_service::payment_methods::UPSTREAM_HOLD_CLOCK_SKEW_SECONDS - 1,
        );
    drain_outbox(&pool, client, after_cutoff, 30).await.unwrap();
    let activates = paykit
        .calls()
        .into_iter()
        .filter(|call| call.path == "/marketplace/payment-requests/activate")
        .count();
    assert_eq!(activates, 1, "expired retry is blocked before network");
    let released: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM paykit_superseded_attempts WHERE order_id = $1 AND invoice_id = $2",
    )
    .bind(order_id)
    .bind(invoice_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        released, 1,
        "lost-response attempt is tracked for reconciliation"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn upstream_worker_polls_durable_invoice_identity_and_confirms_on_time_payment(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    enable_bitcoin_for_review(&app, &paykit, &seller).await;
    let order = create_sat_order(&app, &seller, &buyer).await;
    let order_id = uuid::Uuid::parse_str(&order.order_id).unwrap();
    let (status, body) = send(
        app.router.clone(),
        "POST",
        &format!("/v0/orders/{order_id}/payment-method"),
        Some(&buyer.token),
        &json!({"method":"bitcoin"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");
    let client = app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref());
    drain_outbox(&pool, client, app.clock.now(), 30)
        .await
        .unwrap();
    let (invoice_id, deadline): (uuid::Uuid, chrono::DateTime<chrono::Utc>) =
        sqlx::query_as("SELECT paykit_invoice_id, paykit_expires_at FROM orders WHERE id = $1")
            .bind(order_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    let mut fixture = producer_status_fixture();
    fixture["invoice_id"] = json!(invoice_id);
    fixture["payment_deadline"] = json!(deadline.to_rfc3339());
    fixture["bitcoin"]["confirmations"] = json!(6);
    paykit.set_marketplace_status(invoice_id, fixture);

    assert_eq!(poll_now(&app, app.clock.now()).await, 1);
    let state: String = sqlx::query_scalar("SELECT state FROM payments WHERE order_id = $1")
        .bind(order_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(state, "confirmed");
    let status_call = paykit
        .calls()
        .into_iter()
        .find(|call| call.path == "/marketplace/payment-requests/status")
        .expect("status called");
    assert_eq!(
        status_call.body,
        json!({
            "creator": format!("pubky{}", seller.pubky),
            "invoice_id": invoice_id,
        })
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn upstream_worker_never_auto_pays_while_request_acceptance_lags(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    enable_bitcoin_for_review(&app, &paykit, &seller).await;
    let order = create_sat_order(&app, &seller, &buyer).await;
    let order_id = uuid::Uuid::parse_str(&order.order_id).unwrap();
    let (status, body) = send(
        app.router.clone(),
        "POST",
        &format!("/v0/orders/{order_id}/payment-method"),
        Some(&buyer.token),
        &json!({"method":"bitcoin"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");
    let client = app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref());
    drain_outbox(&pool, client, app.clock.now(), 30)
        .await
        .unwrap();
    let (invoice_id, deadline, original_hold): (
        uuid::Uuid,
        chrono::DateTime<chrono::Utc>,
        chrono::DateTime<chrono::Utc>,
    ) = sqlx::query_as(
        "SELECT paykit_invoice_id, paykit_expires_at, hold_expires_at FROM orders WHERE id = $1",
    )
    .bind(order_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    let mut fixture = producer_status_fixture();
    fixture["invoice_id"] = json!(invoice_id);
    fixture["payment_deadline"] = json!(deadline.to_rfc3339());
    fixture["request_state"] = json!("proposed");
    paykit.set_marketplace_status(invoice_id, fixture);

    assert_eq!(
        poll_now(&app, deadline - chrono::Duration::seconds(1)).await,
        0
    );
    let (payment_state, hold): (String, chrono::DateTime<chrono::Utc>) = sqlx::query_as(
        "SELECT p.state, o.hold_expires_at FROM payments p JOIN orders o ON o.id = p.order_id \
         WHERE o.id = $1",
    )
    .bind(order_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(payment_state, "awaiting_entitlement");
    assert_eq!(hold, original_hold, "status polling never extends hold");

    let next_poll = deadline + chrono::Duration::seconds(app.state.config.paykit_poll_seconds);
    assert_eq!(poll_now(&app, next_poll).await, 1);
    let (payment_state, order_state, hold): (String, String, chrono::DateTime<chrono::Utc>) =
        sqlx::query_as(
            "SELECT p.state, o.state, o.hold_expires_at FROM payments p \
             JOIN orders o ON o.id = p.order_id WHERE o.id = $1",
        )
        .bind(order_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(payment_state, "manual_review");
    assert_ne!(order_state, "paid");
    assert_eq!(hold, original_hold, "manual review preserves original hold");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn upstream_worker_routes_invalid_request_lifecycle_to_manual_review(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    enable_bitcoin_for_review(&app, &paykit, &seller).await;
    let order = create_sat_order(&app, &seller, &buyer).await;
    let order_id = uuid::Uuid::parse_str(&order.order_id).unwrap();
    let (status, body) = send(
        app.router.clone(),
        "POST",
        &format!("/v0/orders/{order_id}/payment-method"),
        Some(&buyer.token),
        &json!({"method":"bitcoin"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");
    let client = app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref());
    drain_outbox(&pool, client, app.clock.now(), 30)
        .await
        .unwrap();
    paykit.fail_marketplace_status_with(409, "invalid_conflict");

    assert_eq!(poll_now(&app, app.clock.now()).await, 1);
    let (payment_state, review_reason, order_state): (String, Option<String>, String) =
        sqlx::query_as(
            "SELECT p.state, p.review_reason, o.state FROM payments p \
             JOIN orders o ON o.id = p.order_id WHERE o.id = $1",
        )
        .bind(order_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(payment_state, "manual_review");
    assert_eq!(review_reason.as_deref(), Some("upstream_inconsistent"));
    assert_ne!(order_state, "paid");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn upstream_expiry_queues_and_delivers_void_without_fork_pins(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    enable_bitcoin_for_review(&app, &paykit, &seller).await;
    let order = create_sat_order(&app, &seller, &buyer).await;
    let (status, body) = send(
        app.router.clone(),
        "POST",
        &format!("/v0/orders/{}/payment-method", order.order_id),
        Some(&buyer.token),
        &json!({ "method": "bitcoin" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");
    let order_id = uuid::Uuid::parse_str(&order.order_id).expect("order id");
    let invoice_id: uuid::Uuid =
        sqlx::query_scalar("SELECT paykit_invoice_id FROM orders WHERE id = $1")
            .bind(order_id)
            .fetch_one(&pool)
            .await
            .expect("invoice persisted");

    let later: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT hold_expires_at FROM orders WHERE id = $1")
            .bind(order_id)
            .fetch_one(&pool)
            .await
            .expect("fixed upstream hold");
    assert!(
        expire_due_payment_windows(&app.state, later)
            .await
            .expect("expiry runs")
            >= 1
    );
    let (api, stack_id, endpoint, activation): (
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
    ) = sqlx::query_as(
        "SELECT paykit_api, paykit_stack_id, paykit_stack_endpoint, \
         paykit_activation_state FROM orders WHERE id = $1",
    )
    .bind(order_id)
    .fetch_one(&pool)
    .await
    .expect("expired order");
    assert_eq!(api.as_deref(), Some("upstream"));
    assert_eq!(stack_id, None);
    assert_eq!(endpoint, None);
    assert_eq!(activation.as_deref(), Some("voided"));
    assert_eq!(
        paykit.invoice(invoice_id).expect("upstream invoice").state,
        "voided"
    );
    assert!(paykit.calls().iter().any(|call| {
        call.path == "/marketplace/payment-requests/void"
            && call.body
                == json!({"creator": format!("pubky{}", seller.pubky), "invoice_id": invoice_id})
    }));
}

async fn get_public_config(app: &TestApp, seller_pubky: &str) -> (StatusCode, Value) {
    send(
        app.router.clone(),
        "GET",
        &format!("/v0/sellers/{seller_pubky}/payment-config"),
        None,
        &Value::Null,
    )
    .await
}

async fn enable_bitcoin(app: &TestApp, token: &str) {
    let (status, body) = send(
        app.router.clone(),
        "PUT",
        "/v0/sellers/me/payment-config",
        Some(token),
        &json!({ "bitcoin_enabled": true }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "config put failed: {body}");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn public_config_offers_bitcoin_only_when_setup_status_is_ready(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool).await;
    let seller = new_actor(&app).await;
    enable_bitcoin(&app, &seller.token).await;

    for (status, expected) in [
        ("ready", true),
        ("setup_required", false),
        ("ready", true),
        ("unavailable", true),
    ] {
        paykit.set_setup_status(&seller.pubky, status);
        app.clock.advance_seconds(16);
        let (http, body) = get_public_config(&app, &seller.pubky).await;
        assert_eq!(http, StatusCode::OK);
        assert_eq!(body["bitcoin_available"], json!(expected), "{status}");
        assert_eq!(
            body["bitcoin_offer_available"],
            json!(true),
            "the rail-wide gate is independent of the seller state"
        );
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn unavailable_serves_the_last_known_value_until_stale_then_closes(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool).await;
    let seller = new_actor(&app).await;
    enable_bitcoin(&app, &seller.token).await;
    paykit.set_setup_status(&seller.pubky, "ready");
    let (_, body) = get_public_config(&app, &seller.pubky).await;
    assert_eq!(body["bitcoin_available"], json!(true));

    paykit.set_setup_status(&seller.pubky, "unavailable");
    app.clock.advance_seconds(16);
    let (_, body) = get_public_config(&app, &seller.pubky).await;
    assert_eq!(
        body["bitcoin_available"],
        json!(true),
        "within the stale window the last answer holds"
    );

    app.clock.advance_seconds(
        app.state.config.paykit_rail_stale_seconds + app.state.config.paykit_poll_seconds,
    );
    let (http, body) = get_public_config(&app, &seller.pubky).await;
    assert_eq!(http, StatusCode::OK);
    assert_eq!(body["bitcoin_available"], json!(false));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_non_2xx_setup_status_never_offers_bitcoin_to_a_new_seller(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool).await;
    let seller = new_actor(&app).await;
    enable_bitcoin(&app, &seller.token).await;
    paykit.set_claimed(&seller.pubky);
    paykit.fail_setup_status_with(503);

    let (http, body) = get_public_config(&app, &seller.pubky).await;
    assert_eq!(
        http,
        StatusCode::OK,
        "the public read never turns into a 503"
    );
    assert_eq!(body["bitcoin_available"], json!(false));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn setup_status_is_not_called_for_a_seller_who_disabled_bitcoin(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool).await;
    let seller = new_actor(&app).await;
    let (status, body) = send(
        app.router.clone(),
        "PUT",
        "/v0/sellers/me/payment-config",
        Some(&seller.token),
        &json!({ "bitcoin_enabled": false, "paypal_merchant_email": "merchant@example.com" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "config put failed: {body}");
    // The seller's own save asks only `bitcoin_setup`; buyers' reads ask nothing.
    assert_eq!(
        body["payment_config"]["bitcoin_setup"],
        json!("setup_required")
    );
    paykit.set_claimed(&seller.pubky);
    let before = paykit.calls().len();

    let (_, body) = get_public_config(&app, &seller.pubky).await;
    assert_eq!(body["bitcoin_available"], json!(false));
    assert_eq!(body["paypal_available"], json!(true));
    assert_eq!(
        paykit.calls().len(),
        before,
        "PayPal-only sellers never reach paykit-server from a public read"
    );
}
