//! A buyer's cancel of an unpaid Paykit-rail order ends the request: a
//! `preparing` request is voided in the cancel transaction and can never be
//! activated afterwards; an activation that already committed at paykit is
//! tracked so money reaching it takes the late-money fork; once money is
//! observed the buyer can no longer cancel. The races run against the
//! contract-verbatim local double, with its activate held open while the
//! cancel commits.

mod common;

use axum::http::StatusCode;
use chrono::{DateTime, Duration, SubsecRound, Utc};
use common::paykit_review::{
    enable_bitcoin, poll_now, status_confirmed, status_detected, OBSERVED_TXID,
};
use common::*;
use marketplace_service::clock::Clock;
use marketplace_service::config::{Config, PaymentConfirmation};
use marketplace_service::payments::{attempt_reference, PaykitApi};
use marketplace_service::workers::{drain_outbox, expire_due_payment_windows};
use serde_json::{json, Value};
use sqlx::{Connection, PgConnection, PgPool};
use uuid::Uuid;

fn order_uuid(order_id: &str) -> Uuid {
    Uuid::parse_str(order_id).expect("order id is a uuid")
}

async fn listing_revision(pool: &PgPool, seller_pubky: &str) -> i64 {
    sqlx::query_scalar("SELECT server_revision FROM listings WHERE aggregate_id = $1")
        .bind(listing_aggregate(seller_pubky))
        .fetch_one(pool)
        .await
        .expect("listing revision")
}

async fn listing_available(pool: &PgPool, seller_pubky: &str) -> i64 {
    sqlx::query_scalar("SELECT available_quantity FROM listings WHERE aggregate_id = $1")
        .bind(listing_aggregate(seller_pubky))
        .fetch_one(pool)
        .await
        .expect("listing quantity")
}

async fn checkout_one(app: &TestApp, seller: &TestActor, buyer: &TestActor) -> String {
    let mut checkout = checkout_command_with_id(&seller.pubky, &Uuid::new_v4().to_string());
    checkout["payload"]["lines"][0]["expected_revision"] =
        json!(listing_revision(&app.pool, &seller.pubky).await);
    let (status, body) = execute(app, &buyer.token, &checkout).await;
    assert_eq!(status, StatusCode::OK, "checkout failed: {body}");
    body["result"]["orders"][0]["id"]
        .as_str()
        .expect("order id present")
        .to_string()
}

async fn bind_bitcoin(app: &TestApp, token: &str, order_id: &str) -> Value {
    let (status, body) = send(
        app.router.clone(),
        "POST",
        &format!("/v0/orders/{order_id}/payment-method"),
        Some(token),
        &json!({ "method": "bitcoin" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "bitcoin bind failed: {body}");
    body
}

/// One SAT unit listed, checked out and bound to bitcoin: the order is
/// `preparing` with its one undelivered `paykit.activate` row.
async fn preparing_order(
    app: &TestApp,
    paykit: &FakePaykit,
    seller: &TestActor,
    buyer: &TestActor,
) -> (String, Uuid) {
    enable_bitcoin(app, paykit, seller).await;
    let (status, body) = execute(app, &seller.token, &register_sat_command(&seller.pubky, 1)).await;
    assert_eq!(status, StatusCode::OK, "register failed: {body}");
    let order_id = checkout_one(app, seller, buyer).await;
    bind_bitcoin(app, &buyer.token, &order_id).await;
    let (invoice_id,): (Uuid,) =
        sqlx::query_as("SELECT paykit_invoice_id FROM orders WHERE id = $1")
            .bind(order_uuid(&order_id))
            .fetch_one(&app.pool)
            .await
            .expect("order row exists");
    (order_id, invoice_id)
}

async fn cancel(app: &TestApp, buyer: &TestActor, order_id: &str) -> (StatusCode, Value) {
    let (revision,): (i64,) = sqlx::query_as("SELECT revision FROM orders WHERE id = $1")
        .bind(order_uuid(order_id))
        .fetch_one(&app.pool)
        .await
        .expect("order row exists");
    let command = order_command(
        "order.cancel_request",
        order_id,
        revision,
        json!({ "reason": "Changed mind" }),
        (Uuid::new_v4().as_u128() % 1_000_000_000_000) as u64,
    );
    execute(app, &buyer.token, &command).await
}

async fn drain(app: &TestApp) -> u64 {
    let paykit = app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref());
    drain_outbox(&app.pool, paykit, app.clock.now(), 30)
        .await
        .expect("drain runs")
}

/// `(order state, payment state, activation state, request state)`.
async fn facts(pool: &PgPool, order_id: &str) -> (String, String, Option<String>, Option<String>) {
    sqlx::query_as(
        "SELECT o.state, p.state, o.paykit_activation_state, o.paykit_request_state \
         FROM orders o JOIN payments p ON p.order_id = o.id WHERE o.id = $1",
    )
    .bind(order_uuid(order_id))
    .fetch_one(pool)
    .await
    .expect("order facts")
}

fn calls_to(paykit: &FakePaykit, suffix: &str) -> Vec<FakePaykitCall> {
    paykit
        .calls()
        .into_iter()
        .filter(|call| call.path.ends_with(suffix))
        .collect()
}

async fn undelivered(pool: &PgPool, kind: &str) -> i64 {
    count(
        pool,
        &format!("SELECT COUNT(*) FROM outbox WHERE kind = '{kind}' AND delivered_at IS NULL"),
    )
    .await
}

// Row 2 — the production bug (order c7e700de): bind, cancel, then the
// outbox pass. The request must never be activated.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn cancel_before_activation_voids_the_prepared_request(pool: PgPool) {
    let (app, paykit) = test_app_with_payments(pool.clone()).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let (order_id, invoice_id) = preparing_order(&app, &paykit, &seller, &buyer).await;
    assert_eq!(
        listing_available(&pool, &seller.pubky).await,
        0,
        "bind holds the unit"
    );

    let (status, body) = cancel(&app, &buyer, &order_id).await;
    assert_eq!(status, StatusCode::OK, "cancel failed: {body}");
    assert_eq!(body["result"]["order"]["state"], json!("cancelled"));
    assert_eq!(body["result"]["order"]["stock_held"], json!(false));
    assert_eq!(body["result"]["order"]["paykit_request_state"], Value::Null);
    assert_eq!(listing_available(&pool, &seller.pubky).await, 1);
    assert_eq!(undelivered(&pool, "paykit.activate").await, 0);
    assert_eq!(undelivered(&pool, "paykit.void").await, 1);

    drain(&app).await;
    assert!(
        calls_to(&paykit, "/activate").is_empty(),
        "no activate reached paykit"
    );
    let voids = calls_to(&paykit, "/void");
    assert_eq!(voids.len(), 1);
    assert_eq!(voids[0].body["reason"], json!("order_cancelled"));
    assert_eq!(
        paykit.invoice(invoice_id).expect("invoice").state,
        "void_cancelled"
    );
    assert_eq!(
        facts(&pool, &order_id).await,
        (
            "cancelled".to_string(),
            "expired".to_string(),
            Some("voided".to_string()),
            None
        )
    );
    assert_eq!(undelivered(&pool, "paykit.void").await, 0);

    // A stale copy of the activate row (a lost delivery mark) is refused.
    sqlx::query(
        "UPDATE outbox SET delivered_at = NULL, lease_until = NULL WHERE kind = 'paykit.activate'",
    )
    .execute(&pool)
    .await
    .expect("mark reset");
    drain(&app).await;
    assert!(
        calls_to(&paykit, "/activate").is_empty(),
        "still no activate"
    );
    assert_eq!(
        facts(&pool, &order_id).await.3,
        None,
        "the request never goes live"
    );
}

// Row 3a — the activate is in flight when the buyer cancels, and paykit
// applies the void first: the late activate is refused.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn cancel_during_activation_voids_first_and_refuses_the_late_activate(pool: PgPool) {
    let (app, paykit) = test_app_with_payments(pool.clone()).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let (order_id, invoice_id) = preparing_order(&app, &paykit, &seller, &buyer).await;
    let gate = paykit.gate_activate(invoice_id, false);

    let state = app.state.clone();
    let now = app.clock.now();
    let in_flight = tokio::spawn(async move {
        let paykit = state
            .payments
            .as_ref()
            .and_then(|payments| payments.paykit.as_ref());
        drain_outbox(&state.pool, paykit, now, 30).await
    });
    gate.entered.notified().await;

    let (status, body) = cancel(&app, &buyer, &order_id).await;
    assert_eq!(status, StatusCode::OK, "cancel failed: {body}");
    drain(&app).await;
    assert_eq!(
        paykit.invoice(invoice_id).expect("invoice").state,
        "void_cancelled",
        "the void reached paykit while the activate was held"
    );

    gate.release.notify_one();
    in_flight.await.expect("drain task").expect("drain runs");
    assert_eq!(
        paykit.invoice(invoice_id).expect("invoice").state,
        "void_cancelled",
        "the late activate was refused"
    );
    assert_eq!(
        facts(&pool, &order_id).await,
        (
            "cancelled".to_string(),
            "expired".to_string(),
            Some("voided".to_string()),
            None
        )
    );
    assert_eq!(listing_available(&pool, &seller.pubky).await, 1);
    assert_eq!(undelivered(&pool, "paykit.activate").await, 0);
    assert_eq!(undelivered(&pool, "paykit.void").await, 0);
}

// Row 3b + row 10 + row 7 — paykit committed the activate before the void
// landed (its response was still in flight when the cancel committed). The
// invoice is live, so the order tracks it again, the refused void changes
// nothing, and money reaching it completes the order through the
// late-money fork while the unit is free.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn cancel_racing_a_committed_activation_keeps_the_invoice_observed(pool: PgPool) {
    let (app, paykit) = test_app_with_payments(pool.clone()).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let (order_id, invoice_id) = preparing_order(&app, &paykit, &seller, &buyer).await;
    let gate = paykit.gate_activate(invoice_id, true);

    let state = app.state.clone();
    let now = app.clock.now();
    let in_flight = tokio::spawn(async move {
        let paykit = state
            .payments
            .as_ref()
            .and_then(|payments| payments.paykit.as_ref());
        drain_outbox(&state.pool, paykit, now, 30).await
    });
    gate.entered.notified().await;
    assert_eq!(
        paykit.invoice(invoice_id).expect("invoice").state,
        "observing"
    );

    let (status, body) = cancel(&app, &buyer, &order_id).await;
    assert_eq!(status, StatusCode::OK, "cancel failed: {body}");
    gate.release.notify_one();
    in_flight.await.expect("drain task").expect("drain runs");
    assert_eq!(
        facts(&pool, &order_id).await,
        (
            "cancelled".to_string(),
            "expired".to_string(),
            Some("active".to_string()),
            Some("pending".to_string())
        ),
        "the live invoice is tracked on the cancelled order"
    );

    // The void row meets a published invoice: refused, the tracking stays.
    drain(&app).await;
    assert_eq!(calls_to(&paykit, "/void").len(), 1);
    assert_eq!(undelivered(&pool, "paykit.void").await, 0);
    assert_eq!(
        paykit.invoice(invoice_id).expect("invoice").state,
        "observing"
    );
    assert_eq!(facts(&pool, &order_id).await.3.as_deref(), Some("pending"));

    // Money arrives anyway: the #50 fork completes the order (unit free).
    let reference = attempt_reference(order_uuid(&order_id), 1);
    paykit.set_status(&reference, status_confirmed("exclusive", true, 2));
    assert!(poll_now(&app, app.clock.now() + chrono::Duration::seconds(60)).await >= 1);
    let (order_state, payment_state, ..) = facts(&pool, &order_id).await;
    assert_eq!(order_state, "paid");
    assert_eq!(payment_state, "confirmed");
    assert_eq!(listing_available(&pool, &seller.pubky).await, 0);
}

// Row 4 + row 7 — the request was already published when the buyer
// cancels: no paykit call, the payment ends, the tail keeps observing, and
// money that arrives after a second buyer took the unit is refund-required.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn cancel_after_activation_expires_the_payment_and_keeps_tail_observation(pool: PgPool) {
    let (app, paykit) = test_app_with_payments(pool.clone()).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let (order_id, invoice_id) = preparing_order(&app, &paykit, &seller, &buyer).await;
    drain(&app).await;
    assert_eq!(
        facts(&pool, &order_id).await.3.as_deref(),
        Some("pending"),
        "the request is live"
    );
    let calls_before = paykit.calls().len();

    let (status, body) = cancel(&app, &buyer, &order_id).await;
    assert_eq!(status, StatusCode::OK, "cancel failed: {body}");
    assert_eq!(
        facts(&pool, &order_id).await,
        (
            "cancelled".to_string(),
            "expired".to_string(),
            Some("active".to_string()),
            Some("pending".to_string())
        )
    );
    assert_eq!(undelivered(&pool, "paykit.void").await, 0);
    drain(&app).await;
    assert_eq!(
        paykit.calls().len(),
        calls_before,
        "cancel sends paykit nothing"
    );
    assert_eq!(
        paykit.invoice(invoice_id).expect("invoice").state,
        "observing"
    );
    assert_eq!(listing_available(&pool, &seller.pubky).await, 1);

    // A second buyer takes the released unit.
    let second = new_actor(&app).await;
    let second_order = checkout_one(&app, &seller, &second).await;
    bind_bitcoin(&app, &second.token, &second_order).await;
    assert_eq!(listing_available(&pool, &seller.pubky).await, 0);

    let reference = attempt_reference(order_uuid(&order_id), 1);
    paykit.set_status(&reference, status_confirmed("exclusive", true, 2));
    assert!(poll_now(&app, app.clock.now() + chrono::Duration::seconds(60)).await >= 1);
    let (order_state, payment_state, reason): (String, String, Option<String>) = sqlx::query_as(
        "SELECT o.state, p.state, p.review_reason \
         FROM orders o JOIN payments p ON p.order_id = o.id WHERE o.id = $1",
    )
    .bind(order_uuid(&order_id))
    .fetch_one(&pool)
    .await
    .expect("order facts");
    assert_eq!(order_state, "cancelled");
    assert_eq!(payment_state, "manual_review");
    assert_eq!(reason.as_deref(), Some("refund_required"));
}

/// An upstream order whose request is prepared and not yet activated.
async fn prepared_upstream_order(pool: &PgPool) -> (TestApp, FakePaykit, TestActor, String, Uuid) {
    let config = Config {
        payment_confirmation: PaymentConfirmation::Seller,
        ..Config::for_tests()
    };
    let (app, paykit) =
        test_app_with_paykit_api_config(pool.clone(), config, PaykitApi::Upstream).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let (order_id, invoice_id) = preparing_order(&app, &paykit, &seller, &buyer).await;
    (app, paykit, buyer, order_id, invoice_id)
}

/// An upstream order whose request is out and unpaid.
async fn sent_upstream_order(pool: &PgPool) -> (TestApp, FakePaykit, TestActor, String, Uuid) {
    let (app, paykit, buyer, order_id, invoice_id) = prepared_upstream_order(pool).await;
    drain(&app).await;
    assert_eq!(paykit.invoice(invoice_id).expect("invoice").state, "active");
    (app, paykit, buyer, order_id, invoice_id)
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn cancel_withdraws_a_sent_request_and_keeps_watching_it(pool: PgPool) {
    let (app, paykit, buyer, order_id, invoice_id) = sent_upstream_order(&pool).await;

    let (status, body) = cancel(&app, &buyer, &order_id).await;
    assert_eq!(status, StatusCode::OK, "cancel failed: {body}");
    drain(&app).await;

    let withdrawn = calls_to(&paykit, "/marketplace/payment-requests/cancel");
    assert_eq!(withdrawn.len(), 1);
    assert_eq!(withdrawn[0].body["invoice_id"], json!(invoice_id));
    assert_eq!(
        paykit.invoice(invoice_id).expect("invoice").state,
        "canceled"
    );
    assert_eq!(
        facts(&pool, &order_id).await,
        (
            "cancelled".to_string(),
            "expired".to_string(),
            Some("active".to_string()),
            Some("pending".to_string())
        ),
        "money that crosses the cancel is still found"
    );
    app.clock.advance_seconds(60);
    drain(&app).await;
    assert_eq!(undelivered(&pool, "paykit.void").await, 0);
    assert_eq!(
        calls_to(&paykit, "/marketplace/payment-requests/cancel").len(),
        1
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn withdrawing_is_retried_until_paykit_answers(pool: PgPool) {
    let not_now = [
        (503, "unavailable"),
        (429, "rate_limited"),
        (408, "request_timeout"),
        (425, "too_early"),
    ];
    for (status, code) in not_now {
        let (app, paykit, buyer, order_id, invoice_id) = sent_upstream_order(&pool).await;
        let (canceled, body) = cancel(&app, &buyer, &order_id).await;
        assert_eq!(canceled, StatusCode::OK, "cancel failed: {body}");
        // First the void isn't answered, then the cancel that follows it.
        paykit.fail_commands_with(status, code);
        drain(&app).await;
        assert_eq!(undelivered(&pool, "paykit.void").await, 1, "void {status}");
        paykit.clear_command_failure();
        paykit.set_cancel_failure(Some((status, code)));
        app.clock.advance_seconds(60);
        drain(&app).await;
        assert_eq!(undelivered(&pool, "paykit.void").await, 1, "{status}");

        paykit.set_cancel_failure(None);
        app.clock.advance_seconds(60);
        drain(&app).await;
        assert_eq!(undelivered(&pool, "paykit.void").await, 0, "{status}");
        assert_eq!(
            paykit.invoice(invoice_id).expect("invoice").state,
            "canceled",
            "{status}"
        );
    }

    let (app, paykit, buyer, order_id, _) = sent_upstream_order(&pool).await;
    paykit.set_cancel_failure(Some((503, "unavailable")));
    let (status, body) = cancel(&app, &buyer, &order_id).await;
    assert_eq!(status, StatusCode::OK, "cancel failed: {body}");
    drain(&app).await;
    assert_eq!(undelivered(&pool, "paykit.void").await, 1);

    // Picking the same method again answers with the canceled order and
    // starts no second request.
    let (status, body) = send(
        app.router.clone(),
        "POST",
        &format!("/v0/orders/{order_id}/payment-method"),
        Some(&buyer.token),
        &json!({ "method": "bitcoin" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["order"]["state"], json!("cancelled"));
    assert_eq!(calls_to(&paykit, "/prepare").len(), 1);

    // Paykit has seen a payment meanwhile: nothing is left to withdraw, and
    // the status poll still watches the request.
    paykit.set_cancel_failure(Some((409, "payment_detected")));
    app.clock.advance_seconds(60);
    drain(&app).await;
    assert_eq!(undelivered(&pool, "paykit.void").await, 0);
    assert_eq!(facts(&pool, &order_id).await.3.as_deref(), Some("pending"));
}

/// The buyer pays, then cancels before anyone has seen the payment. It
/// arrives in a block afterwards and waits for the seller, with the order
/// still canceled and its unit back in stock.
async fn payment_on_its_way_at_the_cancel(
    pool: PgPool,
    refusal: Option<(u16, &str)>,
    request_state: &str,
) {
    let (app, paykit, buyer, order_id, invoice_id) = sent_upstream_order(&pool).await;
    paykit.set_cancel_failure(refusal);
    let (status, body) = cancel(&app, &buyer, &order_id).await;
    assert_eq!(status, StatusCode::OK, "cancel failed: {body}");
    drain(&app).await;
    assert_eq!(
        calls_to(&paykit, "/marketplace/payment-requests/cancel").len(),
        1
    );
    assert_eq!(undelivered(&pool, "paykit.void").await, 0);
    the_payment_waits_for_the_seller(&app, &paykit, &order_id, invoice_id, request_state).await;
}

/// The deadline the service has for the order's request.
async fn stored_deadline(pool: &PgPool, order_id: &str) -> Option<DateTime<Utc>> {
    sqlx::query_scalar("SELECT paykit_expires_at FROM orders WHERE id = $1")
        .bind(order_uuid(order_id))
        .fetch_one(pool)
        .await
        .expect("order row exists")
}

/// Paykit's own deadline for the request.
fn deadline_at_paykit(paykit: &FakePaykit, invoice_id: Uuid) -> DateTime<Utc> {
    let invoice = paykit.invoice(invoice_id).expect("invoice");
    invoice.expires_at.parse().expect("a deadline")
}

/// Polls the canceled order twice: Paykit has seen nothing yet, then the
/// payment is in a block.
async fn the_payment_waits_for_the_seller(
    app: &TestApp,
    paykit: &FakePaykit,
    order_id: &str,
    invoice_id: Uuid,
    request_state: &str,
) {
    let pool = &app.pool;
    let (total_sats, seller): (i64, String) =
        sqlx::query_as("SELECT paykit_total_sats, seller_pubky FROM orders WHERE id = $1")
            .bind(order_uuid(order_id))
            .fetch_one(pool)
            .await
            .expect("order row exists");
    let deadline = deadline_at_paykit(paykit, invoice_id);
    let now = app.clock.now();
    let mut answer = json!({
        "invoice_id": invoice_id,
        "state": "active",
        "proposal_delivery_state": "delivered",
        "request_state": request_state,
        "payment_state": "undetected",
        "activated_at": now.to_rfc3339(),
        "payment_deadline": deadline.to_rfc3339(),
        "bitcoin": null,
        "outcome": null,
        "resolved_at": null,
    });
    paykit.set_marketplace_status(invoice_id, answer.clone());
    assert_eq!(poll_now(app, now + Duration::seconds(60)).await, 0);
    assert_eq!(
        stored_deadline(pool, order_id).await,
        Some(deadline.trunc_subsecs(6))
    );

    answer["payment_state"] = json!("confirmed");
    answer["bitcoin"] = json!({
        "txid": OBSERVED_TXID,
        "observed_sats": total_sats,
        "confirmations": 1,
        "amount_matched": true,
        "paid_on_time": true,
    });
    paykit.set_marketplace_status(invoice_id, answer);
    assert_eq!(poll_now(app, now + Duration::seconds(120)).await, 1);
    let (order_state, payment_state, ..) = facts(pool, order_id).await;
    assert_eq!(
        (order_state.as_str(), payment_state.as_str()),
        ("cancelled", "manual_review")
    );
    let (reason,): (Option<String>,) =
        sqlx::query_as("SELECT review_reason FROM payments WHERE order_id = $1")
            .bind(order_uuid(order_id))
            .fetch_one(pool)
            .await
            .expect("payment row exists");
    assert_eq!(reason.as_deref(), Some("late_settlement"));
    assert_eq!(listing_available(pool, &seller).await, 1);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_payment_that_follows_the_withdrawal_waits_for_the_seller(pool: PgPool) {
    payment_on_its_way_at_the_cancel(pool, None, "canceled").await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_payment_paykit_saw_before_the_withdrawal_waits_for_the_seller(pool: PgPool) {
    payment_on_its_way_at_the_cancel(pool, Some((409, "payment_detected")), "accepted").await;
}

/// The activation never reached Paykit: the void ends the request, also when
/// Paykit first takes it for active, and no activation follows.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn cancel_voids_a_request_that_was_never_activated(pool: PgPool) {
    let (app, paykit) = test_app_with_upstream_paykit(pool.clone()).await;
    for taken_for_active in [false, true] {
        let seller = new_actor(&app).await;
        let buyer = new_actor(&app).await;
        let (order_id, invoice_id) = preparing_order(&app, &paykit, &seller, &buyer).await;
        let (status, body) = cancel(&app, &buyer, &order_id).await;
        assert_eq!(status, StatusCode::OK, "cancel failed: {body}");

        if taken_for_active {
            paykit.set_invoice_state(invoice_id, "active");
            paykit.set_cancel_failure(Some((409, "invoice_not_activated")));
            drain(&app).await;
            assert_eq!(undelivered(&pool, "paykit.void").await, 1);
            paykit.set_invoice_state(invoice_id, "prepared");
            app.clock.advance_seconds(60);
        }
        drain(&app).await;
        assert_eq!(paykit.invoice(invoice_id).expect("invoice").state, "voided");
        assert_eq!(undelivered(&pool, "paykit.void").await, 0);

        // A stale copy of the activate row is refused.
        sqlx::query(
            "UPDATE outbox SET delivered_at = NULL, lease_until = NULL \
             WHERE kind = 'paykit.activate'",
        )
        .execute(&pool)
        .await
        .expect("mark reset");
        drain(&app).await;
        assert!(calls_to(&paykit, "/activate").is_empty());
        assert_eq!(
            facts(&pool, &order_id).await,
            (
                "cancelled".to_string(),
                "expired".to_string(),
                Some("voided".to_string()),
                None
            )
        );
    }
}

/// The activation reached Paykit, but its answer never came back: the order
/// doesn't know the payment deadline when the buyer cancels it.
async fn cancel_after_a_lost_activation(
    pool: &PgPool,
    refusal: Option<(u16, &str)>,
) -> (TestApp, FakePaykit, String, Uuid) {
    let (app, paykit, buyer, order_id, invoice_id) = prepared_upstream_order(pool).await;
    paykit.set_invoice_state(invoice_id, "active");
    paykit.set_cancel_failure(refusal);
    let (status, body) = cancel(&app, &buyer, &order_id).await;
    assert_eq!(status, StatusCode::OK, "cancel failed: {body}");
    drain(&app).await;
    assert_eq!(
        calls_to(&paykit, "/marketplace/payment-requests/cancel").len(),
        1
    );
    let (order_state, _, activation, request) = facts(pool, &order_id).await;
    assert_eq!(order_state, "cancelled");
    assert_eq!(activation.as_deref(), Some("active"));
    assert_eq!(request.as_deref(), Some("pending"));
    assert_eq!(stored_deadline(pool, &order_id).await, None);
    (app, paykit, order_id, invoice_id)
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn cancel_withdraws_a_request_whose_activation_won_the_race(pool: PgPool) {
    let (app, paykit, order_id, invoice_id) = cancel_after_a_lost_activation(&pool, None).await;
    assert_eq!(
        paykit.invoice(invoice_id).expect("invoice").state,
        "canceled"
    );
    the_payment_waits_for_the_seller(&app, &paykit, &order_id, invoice_id, "canceled").await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_payment_seen_before_the_lost_activation_was_withdrawn_is_found(pool: PgPool) {
    let refusal = Some((409, "payment_detected"));
    let (app, paykit, order_id, invoice_id) = cancel_after_a_lost_activation(&pool, refusal).await;
    the_payment_waits_for_the_seller(&app, &paykit, &order_id, invoice_id, "accepted").await;
}

/// Paykit loses the request before any poll has read its deadline: the
/// latest one it can have had decides when the seller is asked.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_request_lost_before_its_deadline_was_read_goes_to_review(pool: PgPool) {
    let (app, _paykit, order_id, _) = cancel_after_a_lost_activation(&pool, None).await;
    let latest: DateTime<Utc> = sqlx::query_scalar(
        "SELECT paykit_prepare_expires_at + make_interval(secs => paykit_payment_window_seconds) \
         FROM orders WHERE id = $1",
    )
    .bind(order_uuid(&order_id))
    .fetch_one(&pool)
    .await
    .expect("the request's bounds");
    // The double has no status for the invoice: paykit-server's own 404.
    assert_eq!(poll_now(&app, latest - Duration::minutes(1)).await, 0);
    assert_eq!(facts(&pool, &order_id).await.1, "expired");
    assert_eq!(poll_now(&app, latest + Duration::minutes(1)).await, 1);
    assert_eq!(facts(&pool, &order_id).await.1, "manual_review");
}

/// The answer to the activation arrives after the cancel: its deadline is
/// kept, and no poll has to find it.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_activation_answered_after_the_cancel_keeps_its_deadline(pool: PgPool) {
    let (app, paykit, buyer, order_id, invoice_id) = prepared_upstream_order(&pool).await;
    let gate = paykit.gate_activate(invoice_id, true);
    let activation = drain(&app);
    let meanwhile = async {
        gate.entered.notified().await;
        let (status, body) = cancel(&app, &buyer, &order_id).await;
        assert_eq!(status, StatusCode::OK, "cancel failed: {body}");
        assert_eq!(facts(&pool, &order_id).await.2.as_deref(), Some("voided"));
        gate.release.notify_one();
    };
    tokio::join!(activation, meanwhile);
    assert_eq!(facts(&pool, &order_id).await.3.as_deref(), Some("pending"));
    assert_eq!(
        stored_deadline(&pool, &order_id).await,
        Some(deadline_at_paykit(&paykit, invoice_id).trunc_subsecs(6))
    );
    drain(&app).await;
    assert_eq!(
        paykit.invoice(invoice_id).expect("invoice").state,
        "canceled"
    );
}

// Rows 5 and 6 — money observed on the request: the buyer can no longer
// cancel and the unit stays held.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn cancel_is_refused_once_bitcoin_money_is_observed(pool: PgPool) {
    let (app, paykit) = test_app_with_payments(pool.clone()).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let (order_id, _invoice_id) = preparing_order(&app, &paykit, &seller, &buyer).await;
    drain(&app).await;
    let reference = attempt_reference(order_uuid(&order_id), 1);
    paykit.set_status(&reference, status_detected("exclusive", 0));
    poll_now(&app, app.clock.now() + chrono::Duration::seconds(60)).await;
    assert_eq!(facts(&pool, &order_id).await.3.as_deref(), Some("detected"));

    for request_state in ["detected", "confirmed"] {
        sqlx::query("UPDATE orders SET paykit_request_state = $2 WHERE id = $1")
            .bind(order_uuid(&order_id))
            .bind(request_state)
            .execute(&pool)
            .await
            .expect("request state set");
        let (status, body) = cancel(&app, &buyer, &order_id).await;
        assert_eq!(status, StatusCode::CONFLICT, "{request_state}: {body}");
        assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
        assert_eq!(
            body["error"]["message"],
            json!("This order can no longer be cancelled.")
        );
        let (order_state, payment_state, ..) = facts(&pool, &order_id).await;
        assert_eq!(order_state, "pending_payment");
        assert_eq!(payment_state, "awaiting_entitlement");
        assert_eq!(listing_available(&pool, &seller.pubky).await, 0);
    }

    // A shared-address seller's detection enters the seller-confirmation
    // window; the buyer cannot cancel out of it either.
    let shared_seller = new_actor(&app).await;
    let shared_buyer = new_actor(&app).await;
    paykit.set_allocation_mode("shared_manual");
    let (shared_order, _) = preparing_order(&app, &paykit, &shared_seller, &shared_buyer).await;
    drain(&app).await;
    let reference = attempt_reference(order_uuid(&shared_order), 1);
    paykit.set_status(&reference, status_detected("shared_manual", 0));
    assert_eq!(poll_now(&app, app.clock.now()).await, 1);
    assert_eq!(
        facts(&pool, &shared_order).await.3.as_deref(),
        Some("awaiting_seller_confirmation")
    );
    let (status, body) = cancel(&app, &shared_buyer, &shared_order).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
    assert_eq!(facts(&pool, &shared_order).await.0, "pending_payment");
    assert_eq!(listing_available(&pool, &shared_seller.pubky).await, 0);
}

// Row 8 — an order that left `pending_payment` while its request was still
// `preparing` (a cancel from before cancel voided): the activation arm
// voids instead of publishing.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn activation_arm_refuses_an_order_that_left_pending_payment(pool: PgPool) {
    let (app, paykit) = test_app_with_payments(pool.clone()).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let (order_id, invoice_id) = preparing_order(&app, &paykit, &seller, &buyer).await;
    sqlx::query("UPDATE orders SET state = 'cancelled' WHERE id = $1")
        .bind(order_uuid(&order_id))
        .execute(&pool)
        .await
        .expect("legacy cancel");

    drain(&app).await;
    assert!(
        calls_to(&paykit, "/activate").is_empty(),
        "no activate reached paykit"
    );
    let (_, _, activation, request) = facts(&pool, &order_id).await;
    assert_eq!(activation.as_deref(), Some("voided"));
    assert_eq!(request, None);
    assert_eq!(undelivered(&pool, "paykit.activate").await, 0);

    drain(&app).await;
    let voids = calls_to(&paykit, "/void");
    assert_eq!(voids.len(), 1);
    assert_eq!(voids[0].body["reason"], json!("order_not_payable"));
    assert_eq!(
        paykit.invoice(invoice_id).expect("invoice").state,
        "void_cancelled"
    );
}

/// Holds the order's payment row lock the way a buyer cancel takes it
/// first, runs `worker` until it blocks on that lock, and returns whether
/// the order row was still free (`FOR UPDATE NOWAIT`) at that moment —
/// i.e. whether the worker took the payment before the order.
async fn order_free_while_worker_waits_on_payment<F, T>(
    app: &TestApp,
    order_id: &str,
    worker: F,
) -> (bool, T)
where
    F: std::future::Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    let options = app.pool.connect_options().clone();
    let mut holder = PgConnection::connect_with(&options)
        .await
        .expect("holder connection");
    sqlx::query("BEGIN")
        .execute(&mut holder)
        .await
        .expect("holder transaction");
    sqlx::query("SELECT id FROM payments WHERE order_id = $1 FOR UPDATE")
        .bind(order_uuid(order_id))
        .execute(&mut holder)
        .await
        .expect("hold the payment lock");
    let (holder_pid,): (i32,) = sqlx::query_as("SELECT pg_backend_pid()")
        .fetch_one(&mut holder)
        .await
        .expect("holder pid");

    let running = tokio::spawn(worker);
    let started = tokio::time::Instant::now();
    loop {
        let waiting: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
             WHERE datname = current_database() AND pid <> $1 \
             AND wait_event_type = 'Lock' \
             AND (query ILIKE '%FROM payments%' OR query ILIKE '%UPDATE payments%'))",
        )
        .bind(holder_pid)
        .fetch_one(&app.pool)
        .await
        .expect("lock-wait probe");
        if waiting {
            break;
        }
        assert!(
            started.elapsed() < std::time::Duration::from_secs(10),
            "the worker never waited on the payment lock"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }

    let order_free = sqlx::query("SELECT id FROM orders WHERE id = $1 FOR UPDATE NOWAIT")
        .bind(order_uuid(order_id))
        .execute(&mut holder)
        .await
        .is_ok();
    let _ = sqlx::query("ROLLBACK").execute(&mut holder).await;
    let output = running.await.expect("worker task joins");
    (order_free, output)
}

// Lock order: a terminal activation refusal voids the bind (payment and
// order both written) taking the payment first, like cancel.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn terminal_activation_void_locks_the_payment_before_the_order(pool: PgPool) {
    let (app, paykit) = test_app_with_payments(pool.clone()).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let (order_id, invoice_id) = preparing_order(&app, &paykit, &seller, &buyer).await;
    paykit.script_activate(
        invoice_id,
        vec![FakePaykitReply::Error(409, "prepare_expired".to_string())],
    );

    let state = app.state.clone();
    let now = app.clock.now();
    let (order_free, drained) =
        order_free_while_worker_waits_on_payment(&app, &order_id, async move {
            let paykit = state
                .payments
                .as_ref()
                .and_then(|payments| payments.paykit.as_ref());
            drain_outbox(&state.pool, paykit, now, 30).await
        })
        .await;
    drained.expect("drain runs");
    assert!(
        order_free,
        "the void held the order lock while waiting for the payment"
    );
    let (_, _, activation, request) = facts(&pool, &order_id).await;
    assert_eq!(activation.as_deref(), Some("voided"));
    assert_eq!(request, None);
}

// Lock order: the activation flip (and the re-track it can fall into)
// takes the payment first.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn activation_flip_locks_the_payment_before_the_order(pool: PgPool) {
    let (app, paykit) = test_app_with_payments(pool.clone()).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let (order_id, _invoice_id) = preparing_order(&app, &paykit, &seller, &buyer).await;

    let state = app.state.clone();
    let now = app.clock.now();
    let (order_free, drained) =
        order_free_while_worker_waits_on_payment(&app, &order_id, async move {
            let paykit = state
                .payments
                .as_ref()
                .and_then(|payments| payments.paykit.as_ref());
            drain_outbox(&state.pool, paykit, now, 30).await
        })
        .await;
    drained.expect("drain runs");
    assert!(
        order_free,
        "the flip held the order lock while waiting for the payment"
    );
    let (state, _, activation, request) = facts(&pool, &order_id).await;
    assert_eq!(state, "pending_payment");
    assert_eq!(activation.as_deref(), Some("active"));
    assert_eq!(request.as_deref(), Some("pending"));
}

// Lock order: the hold-expiry void of a `preparing` order expires the
// payment and cancels the order taking the payment first.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn hold_expiry_void_locks_the_payment_before_the_order(pool: PgPool) {
    let (app, paykit) = test_app_with_payments(pool.clone()).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let (order_id, invoice_id) = preparing_order(&app, &paykit, &seller, &buyer).await;
    app.clock.advance_seconds(7_201);

    let state = app.state.clone();
    let now = app.clock.now();
    let (order_free, expired) =
        order_free_while_worker_waits_on_payment(&app, &order_id, async move {
            expire_due_payment_windows(&state, now).await
        })
        .await;
    assert_eq!(expired.expect("expiry runs"), 1);
    assert!(
        order_free,
        "the expiry held the order lock while waiting for the payment"
    );
    assert_eq!(
        facts(&pool, &order_id).await,
        (
            "cancelled".to_string(),
            "expired".to_string(),
            Some("voided".to_string()),
            None
        )
    );
    assert_eq!(
        paykit.invoice(invoice_id).expect("invoice").state,
        "void_cancelled"
    );
}

async fn payment_of(pool: &PgPool, order_id: &str) -> (Uuid, i64) {
    sqlx::query_as("SELECT id, revision FROM payments WHERE order_id = $1")
        .bind(order_uuid(order_id))
        .fetch_one(pool)
        .await
        .expect("payment row")
}

/// Runs an expiry sweep while a separate transaction holds order `skipped`'s
/// payment lock (as a cancel takes it first) and an uncommitted event on
/// order `blocked`'s next payment revision, which parks the sweep's own
/// transaction inside `blocked`'s expiry. Returns whether `skipped`'s order
/// row was free (`FOR UPDATE NOWAIT`) while the sweep's transaction was open.
async fn skipped_order_free_while_sweep_is_open(
    app: &TestApp,
    skipped: &str,
    blocked: &str,
) -> (bool, u64) {
    let options = app.pool.connect_options().clone();
    let mut holder = PgConnection::connect_with(&options)
        .await
        .expect("holder connection");
    sqlx::query("BEGIN")
        .execute(&mut holder)
        .await
        .expect("holder transaction");
    sqlx::query("SELECT id FROM payments WHERE order_id = $1 FOR UPDATE")
        .bind(order_uuid(skipped))
        .execute(&mut holder)
        .await
        .expect("hold the skipped payment lock");
    let (blocked_payment, revision) = payment_of(&app.pool, blocked).await;
    sqlx::query(
        "INSERT INTO events (id, command_id, aggregate_id, revision, actor_pubky, kind, occurred_at) \
         VALUES ($1, $2, $3, $4, 'lock-order-test', 'test.hold', now())",
    )
    .bind(Uuid::new_v4())
    .bind(Uuid::new_v4())
    .bind(format!("payment:{blocked_payment}"))
    .bind(revision + 1)
    .execute(&mut holder)
    .await
    .expect("park the sweep on the blocked payment's next event");
    let (holder_pid,): (i32,) = sqlx::query_as("SELECT pg_backend_pid()")
        .fetch_one(&mut holder)
        .await
        .expect("holder pid");

    let state = app.state.clone();
    let now = app.clock.now();
    let sweep = tokio::spawn(async move { expire_due_payment_windows(&state, now).await });
    let started = tokio::time::Instant::now();
    loop {
        let parked: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
             WHERE datname = current_database() AND pid <> $1 \
             AND wait_event_type = 'Lock' AND query ILIKE '%INSERT INTO events%')",
        )
        .bind(holder_pid)
        .fetch_one(&app.pool)
        .await
        .expect("lock-wait probe");
        if parked {
            break;
        }
        assert!(
            started.elapsed() < std::time::Duration::from_secs(10),
            "the sweep never reached the blocked order's expiry"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }

    let order_free = sqlx::query("SELECT id FROM orders WHERE id = $1 FOR UPDATE NOWAIT")
        .bind(order_uuid(skipped))
        .execute(&mut holder)
        .await
        .is_ok();
    let _ = sqlx::query("ROLLBACK").execute(&mut holder).await;
    let expired = sweep.await.expect("sweep task joins").expect("sweep runs");
    (order_free, expired)
}

// Lock order: the held-window sweep locks the payment before the order. An
// order whose payment a cancel already holds is skipped without its order
// row being locked.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn held_window_sweep_locks_the_payment_before_the_order(pool: PgPool) {
    let (app, paykit) = test_app_with_payments(pool.clone()).await;
    let first_seller = new_actor(&app).await;
    let second_seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let (skipped, _) = preparing_order(&app, &paykit, &first_seller, &buyer).await;
    let (blocked, _) = preparing_order(&app, &paykit, &second_seller, &buyer).await;
    drain(&app).await;
    assert_eq!(facts(&pool, &skipped).await.2.as_deref(), Some("active"));
    assert_eq!(facts(&pool, &blocked).await.2.as_deref(), Some("active"));
    app.clock.advance_seconds(7_201);

    let (order_free, expired) =
        skipped_order_free_while_sweep_is_open(&app, &skipped, &blocked).await;
    assert!(
        order_free,
        "the sweep held a skipped order's row while its payment was locked"
    );
    assert_eq!(expired, 1, "only the order whose payment was free expired");
    assert_eq!(facts(&pool, &blocked).await.0, "cancelled");
    assert_eq!(facts(&pool, &skipped).await.0, "pending_payment");

    // Next tick, with the payment free, the skipped order expires too.
    let expired = expire_due_payment_windows(&app.state, app.clock.now())
        .await
        .expect("sweep runs");
    assert_eq!(expired, 1);
    assert_eq!(facts(&pool, &skipped).await.0, "cancelled");
}

// Lock order: the idle unbound-checkout sweep locks the payment before
// the order, the same way.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn idle_checkout_sweep_locks_the_payment_before_the_order(pool: PgPool) {
    let (app, _paykit) = test_app_with_payments(pool.clone()).await;
    let first_seller = new_actor(&app).await;
    let second_seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    for seller in [&first_seller, &second_seller] {
        let (status, body) =
            execute(&app, &seller.token, &register_sat_command(&seller.pubky, 1)).await;
        assert_eq!(status, StatusCode::OK, "register failed: {body}");
    }
    let skipped = checkout_one(&app, &first_seller, &buyer).await;
    let blocked = checkout_one(&app, &second_seller, &buyer).await;
    app.clock
        .advance_seconds(app.state.config.checkout_hold_window_seconds + 1);

    let (order_free, expired) =
        skipped_order_free_while_sweep_is_open(&app, &skipped, &blocked).await;
    assert!(
        order_free,
        "the sweep held a skipped order's row while its payment was locked"
    );
    assert_eq!(
        expired, 1,
        "only the checkout whose payment was free expired"
    );
    assert_eq!(facts(&pool, &blocked).await.0, "cancelled");
    assert_eq!(facts(&pool, &skipped).await.0, "pending_payment");

    let expired = expire_due_payment_windows(&app.state, app.clock.now())
        .await
        .expect("sweep runs");
    assert_eq!(expired, 1);
    assert_eq!(facts(&pool, &skipped).await.0, "cancelled");
}
