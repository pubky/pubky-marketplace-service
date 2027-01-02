//! Exclusive inventory hold at payment-method bind: per-rail TTL, late_completion /
//! refund_required fork, operator SQL, and same-ms per-rail pipelines.

mod common;

use axum::http::StatusCode;
use chrono::{DateTime, Utc};
use common::paykit_review::{
    bound_order, create_sat_order, enable_bitcoin, poll_now, resolve_call, status_confirmed,
};
use common::*;
use common::{FakePaykit, TestActor};
use marketplace_service::clock::Clock;
use marketplace_service::homeserver::{
    HomeserverFetchOutcome, HomeserverListingClient, HomeserverRawFetchOutcome,
};
use marketplace_service::http::build_router;
use marketplace_service::payments::attempt_reference;
use marketplace_service::workers::{drain_outbox, expire_due_payment_windows};
use serde_json::{json, Value};
use sqlx::PgPool;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::Arc;
use tokio::sync::watch;
use uuid::Uuid;

const HOLDING_COPY: &str =
    "Another buyer's payment is holding this item. If it isn't completed in time, the item restocks.";
const REFUND_REQUIRED_PAID: &str =
    "This payment cannot complete the order. Return the funds, then record the refund.";

async fn put_config(app: &TestApp, token: &str, body: &Value) -> (StatusCode, Value) {
    send(
        app.router.clone(),
        "PUT",
        "/v0/sellers/me/payment-config",
        Some(token),
        body,
    )
    .await
}

async fn bind_method(
    app: &TestApp,
    token: &str,
    order_id: &str,
    method: &str,
) -> (StatusCode, Value) {
    send(
        app.router.clone(),
        "POST",
        &format!("/v0/orders/{order_id}/payment-method"),
        Some(token),
        &json!({ "method": method }),
    )
    .await
}

fn full_config_body() -> Value {
    json!({
        "bitcoin_enabled": true,
        "paypal_merchant_email": "merchant@example.com",
    })
}

async fn hold_row(pool: &PgPool, order_id: &str) -> (bool, Option<String>, Option<String>) {
    let (stock_held, expires, source): (bool, Option<DateTime<Utc>>, Option<String>) =
        sqlx::query_as(
            "SELECT stock_held, hold_expires_at, hold_source FROM orders WHERE id = $1::uuid",
        )
        .bind(order_id)
        .fetch_one(pool)
        .await
        .expect("order row");
    (
        stock_held,
        expires.map(marketplace_service::clock::format_timestamp),
        source,
    )
}

fn ipn_body(order_id: &str) -> String {
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    for (name, value) in [
        ("payment_status", "Completed"),
        ("receiver_email", "merchant@example.com"),
        ("business", "merchant@example.com"),
        ("mc_gross", "137.00"),
        ("mc_currency", "USD"),
        ("custom", order_id),
        ("txn_id", "7XP31449AB123456C"),
    ] {
        serializer.append_pair(name, value);
    }
    serializer.finish()
}

/// Two buyers each `checkout.create` on a qty-1 listing. Both succeed
/// unheld. Then they race payment-method bind: exactly one holds; the
/// loser is 409 with the holding copy.
async fn race_qty_one_binds(
    app: &TestApp,
    seller_pubky: &str,
    first: &TestActor,
    second: &TestActor,
    prefix: u16,
    method: &str,
) -> (String, String, String) {
    let cmd_a = checkout_command_with_id(seller_pubky, &indexed_command_id(prefix, 1));
    let cmd_b = checkout_command_with_id(seller_pubky, &indexed_command_id(prefix, 2));
    let (res_a, res_b) = tokio::join!(
        common::send(
            app.router.clone(),
            "POST",
            "/v1/commands",
            Some(&first.token),
            &cmd_a
        ),
        common::send(
            app.router.clone(),
            "POST",
            "/v1/commands",
            Some(&second.token),
            &cmd_b
        ),
    );
    assert_eq!(res_a.0, StatusCode::OK, "{:?}", res_a.1);
    assert_eq!(res_b.0, StatusCode::OK, "{:?}", res_b.1);
    assert_eq!(res_a.1["result"]["orders"][0]["stock_held"], json!(false));
    assert_eq!(res_b.1["result"]["orders"][0]["stock_held"], json!(false));
    let order_a = res_a.1["result"]["orders"][0]["id"]
        .as_str()
        .unwrap()
        .to_string();
    let payment_a = res_a.1["result"]["payments"][0]["id"]
        .as_str()
        .unwrap()
        .to_string();
    let order_b = res_b.1["result"]["orders"][0]["id"]
        .as_str()
        .unwrap()
        .to_string();
    let payment_b = res_b.1["result"]["payments"][0]["id"]
        .as_str()
        .unwrap()
        .to_string();

    let (bind_a, bind_b) = tokio::join!(
        bind_method(app, &first.token, &order_a, method),
        bind_method(app, &second.token, &order_b, method),
    );
    let mut wins = 0;
    let mut winner: Option<(String, String, String)> = None;
    for (actor, order_id, payment_id, (status, body)) in [
        (first, order_a, payment_a, bind_a),
        (second, order_b, payment_b, bind_b),
    ] {
        if body["ok"] == json!(true) {
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(body["order"]["stock_held"], json!(true));
            wins += 1;
            winner = Some((actor.token.clone(), order_id, payment_id));
        } else {
            assert_eq!(status, StatusCode::CONFLICT, "{body}");
            assert_eq!(body["error"]["message"], json!(HOLDING_COPY));
        }
    }
    assert_eq!(wins, 1);
    winner.expect("one bind winner")
}

/// Two unheld checkouts on a qty-1 listing (sandbox exclusivity is the
/// first-advance lock point, not bind).
async fn two_unheld_qty_one_checkouts(
    app: &TestApp,
    seller_pubky: &str,
    first: &TestActor,
    second: &TestActor,
    prefix: u16,
) -> [(String, String, String); 2] {
    let cmd_a = checkout_command_with_id(seller_pubky, &indexed_command_id(prefix, 1));
    let cmd_b = checkout_command_with_id(seller_pubky, &indexed_command_id(prefix, 2));
    let (res_a, res_b) = tokio::join!(
        common::send(
            app.router.clone(),
            "POST",
            "/v1/commands",
            Some(&first.token),
            &cmd_a
        ),
        common::send(
            app.router.clone(),
            "POST",
            "/v1/commands",
            Some(&second.token),
            &cmd_b
        ),
    );
    assert_eq!(res_a.0, StatusCode::OK, "{:?}", res_a.1);
    assert_eq!(res_b.0, StatusCode::OK, "{:?}", res_b.1);
    let order_a = res_a.1["result"]["orders"][0]["id"]
        .as_str()
        .unwrap()
        .to_string();
    let payment_a = res_a.1["result"]["payments"][0]["id"]
        .as_str()
        .unwrap()
        .to_string();
    let order_b = res_b.1["result"]["orders"][0]["id"]
        .as_str()
        .unwrap()
        .to_string();
    let payment_b = res_b.1["result"]["payments"][0]["id"]
        .as_str()
        .unwrap()
        .to_string();
    [
        (first.token.clone(), order_a, payment_a),
        (second.token.clone(), order_b, payment_b),
    ]
}

async fn listing_revision(pool: &PgPool, seller_pubky: &str) -> i64 {
    sqlx::query_scalar("SELECT server_revision FROM listings WHERE aggregate_id = $1")
        .bind(listing_aggregate(seller_pubky))
        .fetch_one(pool)
        .await
        .expect("revision")
}

async fn bound_sat_qty_one(
    app: &TestApp,
    paykit: &FakePaykit,
    seller: &TestActor,
    buyer: &TestActor,
    mode: &str,
) -> (String, String) {
    paykit.set_allocation_mode(mode);
    enable_bitcoin(app, paykit, seller).await;
    let (status, body) = execute(app, &seller.token, &register_sat_command(&seller.pubky, 1)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let mut checkout = checkout_command_with_id(&seller.pubky, &Uuid::new_v4().to_string());
    checkout["payload"]["lines"][0]["expected_revision"] =
        json!(listing_revision(&app.pool, &seller.pubky).await);
    let (status, body) = execute(app, &buyer.token, &checkout).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let order_id = body["result"]["orders"][0]["id"]
        .as_str()
        .unwrap()
        .to_string();
    let (status, body) = bind_method(app, &buyer.token, &order_id, "bitcoin").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let client = app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref());
    drain_outbox(&app.pool, client, app.clock.now(), 30)
        .await
        .expect("activation delivers");
    (
        order_id.clone(),
        attempt_reference(Uuid::parse_str(&order_id).unwrap(), 1),
    )
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn qty_two_second_checkout_succeeds(pool: PgPool) {
    let app = test_app(pool).await;
    let seller = new_actor(&app).await;
    let first = new_actor(&app).await;
    let second = new_actor(&app).await;
    execute(&app, &seller.token, &register_command(&seller.pubky, 2)).await;

    let (status, first_body) = execute(
        &app,
        &first.token,
        &checkout_command_with_id(&seller.pubky, &indexed_command_id(0xb000, 1)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{first_body}");
    assert_eq!(
        first_body["result"]["orders"][0]["stock_held"],
        json!(false)
    );

    let second_cmd = checkout_command_with_id(&seller.pubky, &indexed_command_id(0xb000, 2));
    let (status, second_body) = execute(&app, &second.token, &second_cmd).await;
    assert_eq!(status, StatusCode::OK, "{second_body}");
    assert_eq!(
        second_body["result"]["orders"][0]["stock_held"],
        json!(false)
    );
    assert_eq!(count(&app.pool, "SELECT COUNT(*) FROM orders").await, 2);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn bind_rearms_fiat_and_bitcoin_windows(pool: PgPool) {
    let (app, paykit) = test_app_with_payments(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    put_config(&app, &seller.token, &full_config_body()).await;
    let order = create_pending_order(&app, &seller, &buyer).await;
    assert_eq!(
        hold_row(&app.pool, &order.order_id).await,
        (false, None, None)
    );

    let (status, body) = bind_method(&app, &buyer.token, &order.order_id, "paypal").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        hold_row(&app.pool, &order.order_id).await,
        (true, Some(ts_after(3_600)), Some("bind".into()))
    );

    let seller_btc = new_actor(&app).await;
    let buyer_btc = new_actor(&app).await;
    enable_bitcoin(&app, &paykit, &seller_btc).await;
    let sat = common::paykit_review::create_sat_order(&app, &seller_btc, &buyer_btc).await;
    assert_eq!(
        hold_row(&app.pool, &sat.order_id).await,
        (false, None, None)
    );
    let (status, body) = bind_method(&app, &buyer_btc.token, &sat.order_id, "bitcoin").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        hold_row(&app.pool, &sat.order_id).await,
        (true, Some(ts_after(7_200)), Some("bind".into()))
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn unbound_checkout_idle_cancels_at_901_without_moving_stock(pool: PgPool) {
    let app = test_app(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    execute(&app, &seller.token, &register_command(&seller.pubky, 1)).await;
    let (status, body) = execute(&app, &buyer.token, &checkout_command(&seller.pubky)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let order_id = body["result"]["orders"][0]["id"]
        .as_str()
        .expect("order id")
        .to_string();

    let still =
        expire_due_payment_windows(&app.state, app.clock.now() + chrono::Duration::seconds(899))
            .await
            .expect("sweep");
    assert_eq!(still, 0);
    let expired =
        expire_due_payment_windows(&app.state, app.clock.now() + chrono::Duration::seconds(901))
            .await
            .expect("sweep");
    assert_eq!(expired, 1);
    let (state, stock_held, reason): (String, bool, Option<String>) = sqlx::query_as(
        "SELECT state, stock_held, cancellation_reason FROM orders WHERE id = $1::uuid",
    )
    .bind(&order_id)
    .fetch_one(&app.pool)
    .await
    .expect("order");
    assert_eq!(state, "cancelled");
    assert!(!stock_held);
    assert_eq!(reason.as_deref(), Some("checkout idle elapsed"));
    let (available, reserved, listing_state): (i64, i64, String) = sqlx::query_as(
        "SELECT available_quantity, reserved_quantity, state FROM listings WHERE aggregate_id = $1",
    )
    .bind(listing_aggregate(&seller.pubky))
    .fetch_one(&app.pool)
    .await
    .expect("listing");
    assert_eq!(
        (available, reserved, listing_state.as_str()),
        (1, 0, "available")
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn operator_sql_selects_only_unbound_pending(pool: PgPool) {
    let app = test_app(pool.clone()).await;
    let now = app.clock.now();
    let unbound = Uuid::new_v4();
    let bound = Uuid::new_v4();
    let auction = Uuid::new_v4();
    for (id, method, auction_id) in [
        (unbound, None, None),
        (bound, Some("paypal"), None),
        (auction, None, Some("listing:seller_boots")),
    ] {
        sqlx::query(
            "INSERT INTO orders (id, auction_aggregate_id, buyer_pubky, seller_pubky, \
             revision, state, lines, subtotal_minor, shipping_minor, total_minor, \
             currency, exponent, guarantee_policy_version, payment_id, payment_method, \
             stock_held, created_at, updated_at) \
             VALUES ($1, $2, 'buyer', 'seller', 1, 'pending_payment', '[]'::jsonb, 0, 0, 0, \
             'USD', 2, 1, $3, $4, false, $5, $5)",
        )
        .bind(id)
        .bind(auction_id)
        .bind(Uuid::new_v4())
        .bind(method)
        .bind(now)
        .execute(&pool)
        .await
        .expect("legacy-shaped insert");
    }

    let unbound_pending: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM orders WHERE state = 'pending_payment' \
         AND stock_held = false AND auction_aggregate_id IS NULL \
         AND drop_aggregate_id IS NULL AND payment_method IS NULL",
    )
    .fetch_one(&pool)
    .await
    .expect("dry-run unbound");
    assert_eq!(unbound_pending, 1);
    let bound_unheld: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM orders WHERE state = 'pending_payment' \
         AND stock_held = false AND payment_method IS NOT NULL \
         AND auction_aggregate_id IS NULL AND drop_aggregate_id IS NULL",
    )
    .fetch_one(&pool)
    .await
    .expect("dry-run bound");
    assert_eq!(bound_unheld, 1);

    let source = include_str!("../../../scripts/expire-unbound-pending.sql");
    assert!(source.contains("UPDATE orders"));
    assert!(
        source
            .lines()
            .filter(|line| line.trim_start().starts_with("UPDATE "))
            .all(|line| line.trim_start().starts_with("--")),
        "operator UPDATE must stay commented"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn same_ms_paypal_pipelines_one_winner(pool: PgPool) {
    let (app, _paykit, _ipn) = test_app_with_payments_and_ipn(pool.clone()).await;
    let seller = new_actor(&app).await;
    put_config(&app, &seller.token, &full_config_body()).await;
    execute(&app, &seller.token, &register_command(&seller.pubky, 1)).await;
    let first = new_actor(&app).await;
    let second = new_actor(&app).await;
    let (_token, order_id, _payment_id) =
        race_qty_one_binds(&app, &seller.pubky, &first, &second, 0xb101, "paypal").await;
    let (status, _) = send_bytes(
        app.router.clone(),
        "POST",
        "/v0/paypal/ipn",
        ipn_body(&order_id).into_bytes(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let paid: String = sqlx::query_scalar("SELECT state FROM orders WHERE id = $1::uuid")
        .bind(&order_id)
        .fetch_one(&app.pool)
        .await
        .expect("order");
    assert_eq!(paid, "paid");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn same_ms_bitcoin_exclusive_pipelines_one_winner(pool: PgPool) {
    let (app, paykit) = test_app_with_payments(pool.clone()).await;
    let seller = new_actor(&app).await;
    enable_bitcoin(&app, &paykit, &seller).await;
    execute(&app, &seller.token, &register_sat_command(&seller.pubky, 1)).await;
    paykit.set_allocation_mode("exclusive");
    let first = new_actor(&app).await;
    let second = new_actor(&app).await;
    let (_token, order_id, _payment_id) =
        race_qty_one_binds(&app, &seller.pubky, &first, &second, 0xb102, "bitcoin").await;
    let client = app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref());
    drain_outbox(&app.pool, client, app.clock.now(), 30)
        .await
        .expect("activation");
    let reference = attempt_reference(Uuid::parse_str(&order_id).unwrap(), 1);
    paykit.set_status(&reference, status_confirmed("exclusive", true, 2));
    assert!(poll_now(&app, app.clock.now()).await >= 1);
    let paid: String = sqlx::query_scalar("SELECT state FROM orders WHERE id = $1::uuid")
        .bind(&order_id)
        .fetch_one(&app.pool)
        .await
        .expect("order");
    assert_eq!(paid, "paid");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn same_ms_bitcoin_ln_pipelines_one_winner(pool: PgPool) {
    let (app, paykit) = test_app_with_payments(pool.clone()).await;
    let seller = new_actor(&app).await;
    enable_bitcoin(&app, &paykit, &seller).await;
    execute(&app, &seller.token, &register_sat_command(&seller.pubky, 1)).await;
    paykit.set_allocation_mode("exclusive");
    let first = new_actor(&app).await;
    let second = new_actor(&app).await;
    let (_token, order_id, _payment_id) =
        race_qty_one_binds(&app, &seller.pubky, &first, &second, 0xb103, "bitcoin").await;
    let client = app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref());
    drain_outbox(&app.pool, client, app.clock.now(), 30)
        .await
        .expect("activation");
    let reference = attempt_reference(Uuid::parse_str(&order_id).unwrap(), 1);
    paykit.set_status(&reference, status_confirmed("exclusive", true, 1));
    assert!(poll_now(&app, app.clock.now()).await >= 1);
    let paid: String = sqlx::query_scalar("SELECT state FROM orders WHERE id = $1::uuid")
        .bind(&order_id)
        .fetch_one(&app.pool)
        .await
        .expect("order");
    assert_eq!(paid, "paid");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn same_ms_sandbox_pipelines_one_winner(pool: PgPool) {
    let app = test_app(pool).await;
    let seller = new_actor(&app).await;
    execute(&app, &seller.token, &register_command(&seller.pubky, 1)).await;
    let first = new_actor(&app).await;
    let second = new_actor(&app).await;
    let pair = two_unheld_qty_one_checkouts(&app, &seller.pubky, &first, &second, 0xb104).await;
    let cmd_a = payment_command(&pair[0].2, 1, "confirmed", 1, 601);
    let cmd_b = payment_command(&pair[1].2, 1, "confirmed", 1, 602);
    let (res_a, res_b) = tokio::join!(
        execute(&app, &pair[0].0, &cmd_a),
        execute(&app, &pair[1].0, &cmd_b),
    );
    let mut paid = 0;
    for (status, body) in [res_a, res_b] {
        if body["ok"] == json!(true) {
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(body["result"]["order"]["state"], json!("paid"));
            paid += 1;
        } else {
            assert_eq!(status, StatusCode::CONFLICT, "{body}");
        }
    }
    assert_eq!(paid, 1, "exactly one sandbox confirm consumes the unit");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn bitcoin_late_completion_when_stock_is_free(pool: PgPool) {
    let (app, paykit) = test_app_with_payments(pool.clone()).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let (order_id, _payment_id, reference) =
        bound_order(&app, &paykit, &seller, &buyer, "exclusive").await;
    let after = app.clock.now() + chrono::Duration::seconds(7300);
    assert!(
        expire_due_payment_windows(&app.state, after)
            .await
            .expect("expire")
            >= 1
    );
    let mut late = status_confirmed("exclusive", true, 2);
    late["late_settlement"] = json!(true);
    paykit.set_status(&reference, late);
    assert!(poll_now(&app, after + chrono::Duration::seconds(60)).await >= 1);
    let (order_state, payment_state, reason): (String, String, Option<String>) = sqlx::query_as(
        "SELECT o.state, p.state, p.review_reason \
         FROM orders o JOIN payments p ON p.order_id = o.id WHERE o.id = $1",
    )
    .bind(Uuid::parse_str(&order_id).unwrap())
    .fetch_one(&pool)
    .await
    .expect("facts");
    assert_eq!(order_state, "paid");
    assert_eq!(payment_state, "confirmed");
    assert!(reason.is_none());
    let n: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM outbox WHERE kind = 'notification.payment_confirmed'",
    )
    .fetch_one(&pool)
    .await
    .expect("notifications");
    assert!(n >= 2, "late_completion notifies buyer and seller: {n}");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn bitcoin_refund_required_when_second_buyer_holds(pool: PgPool) {
    let (app, paykit) = test_app_with_payments(pool.clone()).await;
    let seller = new_actor(&app).await;
    let first = new_actor(&app).await;
    let (order_id, reference) =
        bound_sat_qty_one(&app, &paykit, &seller, &first, "exclusive").await;
    let after = app.clock.now() + chrono::Duration::seconds(7300);
    assert!(
        expire_due_payment_windows(&app.state, after)
            .await
            .expect("expire")
            >= 1
    );
    let second = new_actor(&app).await;
    let mut checkout = checkout_command_with_id(&seller.pubky, &Uuid::new_v4().to_string());
    checkout["payload"]["lines"][0]["expected_revision"] =
        json!(listing_revision(&pool, &seller.pubky).await);
    let (status, body) = execute(&app, &second.token, &checkout).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["result"]["orders"][0]["stock_held"], json!(false));
    let second_order = body["result"]["orders"][0]["id"]
        .as_str()
        .expect("second order")
        .to_string();
    let (status, body) = bind_method(&app, &second.token, &second_order, "bitcoin").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["order"]["stock_held"], json!(true));

    let mut late = status_confirmed("exclusive", true, 2);
    late["late_settlement"] = json!(true);
    paykit.set_status(&reference, late);
    assert!(poll_now(&app, after + chrono::Duration::seconds(60)).await >= 1);
    let (order_state, payment_state, reason): (String, String, Option<String>) = sqlx::query_as(
        "SELECT o.state, p.state, p.review_reason \
         FROM orders o JOIN payments p ON p.order_id = o.id WHERE o.id = $1",
    )
    .bind(Uuid::parse_str(&order_id).unwrap())
    .fetch_one(&pool)
    .await
    .expect("facts");
    assert_eq!(order_state, "cancelled");
    assert_eq!(payment_state, "manual_review");
    assert_eq!(reason.as_deref(), Some("refund_required"));

    let (status, body) = resolve_call(
        &app,
        &seller.token,
        &order_id,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "paid" }),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("refund_required"));
    assert_eq!(body["error"]["message"], json!(REFUND_REQUIRED_PAID));
    let n: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM outbox WHERE kind = 'notification.payment_refund_required'",
    )
    .fetch_one(&pool)
    .await
    .expect("refund notifications");
    assert!(n >= 2, "refund_required notifies both parties: {n}");
}

/// Unheld `pending_payment` (the bound-zombie class the sweep skips) with
/// stock gone: late-cancel must bump `orders.revision` so
/// `refund.record_external` can write the next event instead of colliding
/// on `events_one_per_aggregate_revision`. While the payment is in review the
/// seller's decision there records the refund, so the command waits for it.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn late_cancel_then_record_external_keeps_revision_monotonic(pool: PgPool) {
    let (app, paykit) = test_app_with_payments(pool.clone()).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let (order_id, reference) =
        bound_sat_qty_one(&app, &paykit, &seller, &buyer, "exclusive").await;
    let order_uuid = Uuid::parse_str(&order_id).unwrap();

    sqlx::query("UPDATE orders SET stock_held = false, hold_expires_at = NULL WHERE id = $1")
        .bind(order_uuid)
        .execute(&pool)
        .await
        .expect("force unheld zombie");
    sqlx::query(
        "UPDATE listings SET available_quantity = 0, reserved_quantity = 0, \
         sold_quantity = total_quantity, state = 'sold' WHERE aggregate_id = $1",
    )
    .bind(listing_aggregate(&seller.pubky))
    .execute(&pool)
    .await
    .expect("deplete stock");

    let after = app.clock.now() + chrono::Duration::seconds(7300);
    assert_eq!(
        expire_due_payment_windows(&app.state, after)
            .await
            .expect("expire skips unheld"),
        0,
        "unheld pending_payment is not expire_held_order"
    );

    let mut late = status_confirmed("exclusive", true, 2);
    late["late_settlement"] = json!(true);
    paykit.set_status(&reference, late);
    assert!(poll_now(&app, after + chrono::Duration::seconds(60)).await >= 1);

    let (order_state, payment_state, reason, order_revision, total_minor): (
        String,
        String,
        Option<String>,
        i64,
        i64,
    ) = sqlx::query_as(
        "SELECT o.state, p.state, p.review_reason, o.revision, o.total_minor \
         FROM orders o JOIN payments p ON p.order_id = o.id WHERE o.id = $1",
    )
    .bind(order_uuid)
    .fetch_one(&pool)
    .await
    .expect("facts");
    assert_eq!(order_state, "cancelled");
    assert_eq!(payment_state, "manual_review");
    assert_eq!(reason.as_deref(), Some("refund_required"));
    assert_order_event_revisions_match(&pool, &order_id, order_revision).await;

    let record_refund = async |command_number| {
        execute(
            &app,
            &seller.token,
            &order_command(
                "refund.record_external",
                &order_id,
                order_revision,
                json!({
                    "amount_minor": total_minor,
                    "transaction_id": "bitcoin-tx-evidence-123",
                }),
                command_number,
            ),
        )
        .await
    };
    let (status, body) = record_refund(1_501).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"), "{body}");
    let (status, body) = resolve_call(
        &app,
        &seller.token,
        &order_id,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "abandoned", "reason": "returning it from my wallet" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let (status, body) = record_refund(1_502).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["result"]["order"]["state"], json!("refunded_external"));

    let (final_revision,): (i64,) = sqlx::query_as("SELECT revision FROM orders WHERE id = $1")
        .bind(order_uuid)
        .fetch_one(&pool)
        .await
        .expect("final revision");
    assert!(
        final_revision > order_revision,
        "record_external must bump past the late-cancel revision"
    );
    assert_order_event_revisions_match(&pool, &order_id, final_revision).await;
}

async fn assert_order_event_revisions_match(pool: &PgPool, order_id: &str, order_revision: i64) {
    let aggregate = format!("order:{order_id}");
    let (max_event, event_count): (Option<i64>, i64) =
        sqlx::query_as("SELECT MAX(revision), COUNT(*) FROM events WHERE aggregate_id = $1")
            .bind(&aggregate)
            .fetch_one(pool)
            .await
            .expect("event revisions");
    assert_eq!(
        max_event,
        Some(order_revision),
        "orders.revision must equal max(events.revision) for {aggregate}"
    );
    assert_eq!(
        event_count, order_revision,
        "order event revisions must be contiguous 1..={order_revision}"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn paypal_ipn_after_expire_with_stock_gone_is_refund_required(pool: PgPool) {
    let (app, _paykit, _ipn) = test_app_with_payments_and_ipn(pool.clone()).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    put_config(&app, &seller.token, &full_config_body()).await;
    let order = create_pending_order(&app, &seller, &buyer).await;
    let (status, body) = bind_method(&app, &buyer.token, &order.order_id, "paypal").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let after = app.clock.now() + chrono::Duration::seconds(3700);
    assert!(
        expire_due_payment_windows(&app.state, after)
            .await
            .expect("expire")
            >= 1
    );
    sqlx::query(
        "UPDATE listings SET available_quantity = 0, reserved_quantity = 0, \
         sold_quantity = total_quantity, state = 'sold' WHERE aggregate_id = $1",
    )
    .bind(listing_aggregate(&seller.pubky))
    .execute(&pool)
    .await
    .expect("sold out");
    let (status, _) = send_bytes(
        app.router.clone(),
        "POST",
        "/v0/paypal/ipn",
        ipn_body(&order.order_id).into_bytes(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let reason: Option<String> =
        sqlx::query_scalar("SELECT review_reason FROM payments WHERE order_id = $1::uuid")
            .bind(&order.order_id)
            .fetch_one(&pool)
            .await
            .expect("reason");
    assert_eq!(reason.as_deref(), Some("refund_required"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn sandbox_confirm_inside_window_pays_held_checkout(pool: PgPool) {
    let app = test_app(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_order(&app, &seller, &buyer).await;
    let (status, body) = execute(
        &app,
        &buyer.token,
        &payment_command(&order.payment_id, 1, "confirmed", 1, 501),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["result"]["order"]["state"], json!("paid"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn bitcoin_exclusive_confirm_inside_window_pays(pool: PgPool) {
    let (app, paykit) = test_app_with_payments(pool.clone()).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let (order_id, _payment_id, reference) =
        bound_order(&app, &paykit, &seller, &buyer, "exclusive").await;
    paykit.set_status(&reference, status_confirmed("exclusive", true, 2));
    assert!(poll_now(&app, app.clock.now()).await >= 1);
    let state: String = sqlx::query_scalar("SELECT state FROM orders WHERE id = $1")
        .bind(Uuid::parse_str(&order_id).unwrap())
        .fetch_one(&pool)
        .await
        .expect("state");
    assert_eq!(state, "paid");
    let _ = attempt_reference(Uuid::parse_str(&order_id).unwrap(), 1);
    let client = app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref());
    drain_outbox(&app.pool, client, app.clock.now(), 5)
        .await
        .ok();
}

async fn listing_qty(pool: &PgPool, seller_pubky: &str) -> (i64, i64, i64, String) {
    sqlx::query_as(
        "SELECT available_quantity, reserved_quantity, sold_quantity, state \
         FROM listings WHERE aggregate_id = $1",
    )
    .bind(listing_aggregate(seller_pubky))
    .fetch_one(pool)
    .await
    .expect("listing")
}

async fn null_the_hold_window(pool: &PgPool, order_id: &str) {
    sqlx::query("UPDATE orders SET hold_expires_at = NULL WHERE id = $1::uuid")
        .bind(order_id)
        .execute(pool)
        .await
        .expect("null the window");
}

/// Pre-#50: a held unpaid order with no `hold_expires_at` is already
/// elapsed. The next worker tick restocks and cancels it.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn legacy_null_expiry_hold_expires_on_the_next_worker_tick(pool: PgPool) {
    let app = test_app(pool.clone()).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    execute(&app, &seller.token, &register_command(&seller.pubky, 1)).await;
    let (_, body) = execute(&app, &buyer.token, &checkout_command(&seller.pubky)).await;
    let order_id = body["result"]["orders"][0]["id"]
        .as_str()
        .expect("order id")
        .to_string();
    let payment_id = body["result"]["payments"][0]["id"]
        .as_str()
        .expect("payment id")
        .to_string();
    let (status, body) = execute(
        &app,
        &buyer.token,
        &payment_command(&payment_id, 1, "detected", 0, 1_219),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        listing_qty(&app.pool, &seller.pubky).await,
        (0, 1, 0, "reserved".to_string())
    );
    assert_eq!(
        expire_due_payment_windows(&app.state, app.clock.now())
            .await
            .expect("armed window"),
        0,
        "a future hold_expires_at is not due at now"
    );

    null_the_hold_window(&app.pool, &order_id).await;
    assert_eq!(
        hold_row(&app.pool, &order_id).await,
        (true, None, Some("sandbox".into()))
    );

    let expired = expire_due_payment_windows(&app.state, app.clock.now())
        .await
        .expect("null window is due");
    assert_eq!(expired, 1);
    let (state, stock_held, reason): (String, bool, Option<String>) = sqlx::query_as(
        "SELECT state, stock_held, cancellation_reason FROM orders WHERE id = $1::uuid",
    )
    .bind(&order_id)
    .fetch_one(&app.pool)
    .await
    .expect("order");
    assert_eq!(state, "cancelled");
    assert!(!stock_held);
    assert_eq!(reason.as_deref(), Some("payment window elapsed"));
    assert_eq!(
        listing_qty(&app.pool, &seller.pubky).await,
        (1, 0, 0, "available".to_string())
    );
}

/// Pre-#50: buyer cancel of a held unpaid order with no window must land
/// in `cancelled`, even when the listing no longer accounts the reserved
/// unit — not hang in `cancel_requested`.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn legacy_null_expiry_hold_cancel_completes(pool: PgPool) {
    let app = test_app(pool.clone()).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    execute(&app, &seller.token, &register_command(&seller.pubky, 1)).await;
    let (_, body) = execute(&app, &buyer.token, &checkout_command(&seller.pubky)).await;
    let order_id = body["result"]["orders"][0]["id"]
        .as_str()
        .expect("order id")
        .to_string();
    let payment_id = body["result"]["payments"][0]["id"]
        .as_str()
        .expect("payment id")
        .to_string();
    let (status, body) = execute(
        &app,
        &buyer.token,
        &payment_command(&payment_id, 1, "detected", 0, 1_219),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    null_the_hold_window(&app.pool, &order_id).await;
    sqlx::query(
        "UPDATE listings SET available_quantity = 1, reserved_quantity = 0, state = 'available' \
         WHERE aggregate_id = $1",
    )
    .bind(listing_aggregate(&seller.pubky))
    .execute(&app.pool)
    .await
    .expect("unaccount the reserved unit");

    let revision: i64 = sqlx::query_scalar("SELECT revision FROM orders WHERE id = $1::uuid")
        .bind(&order_id)
        .fetch_one(&app.pool)
        .await
        .expect("revision");
    let (status, cancelled) = execute(
        &app,
        &buyer.token,
        &order_command(
            "order.cancel_request",
            &order_id,
            revision,
            json!({ "reason": "Changed mind" }),
            1_220,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "cancel failed: {cancelled}");
    assert_eq!(cancelled["result"]["order"]["state"], json!("cancelled"));
    assert_ne!(
        cancelled["result"]["order"]["state"],
        json!("cancel_requested")
    );
    assert_eq!(
        listing_qty(&app.pool, &seller.pubky).await,
        (1, 0, 0, "available".to_string())
    );
}

/// Records from the command mirror, except that the drop records and raw
/// listing records of the seller named in `stalled_seller` wait for
/// `release`: the reads `drop.sync` and the offer commands make, which any
/// signed-in actor can send for any key. Every other read records how many
/// database transactions were open while it ran.
struct StallingHomeserver {
    pool: PgPool,
    stalled_seller: std::sync::Mutex<String>,
    release: watch::Sender<bool>,
    stalled_reads: AtomicUsize,
    open_during_reads: std::sync::Mutex<Vec<i64>>,
}

impl StallingHomeserver {
    async fn stall_if_named(&self, seller_pubky: &str) -> bool {
        if *self.stalled_seller.lock().expect("lock") != seller_pubky {
            let open: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM pg_stat_activity \
                 WHERE datname = current_database() AND backend_type = 'client backend' \
                 AND pid <> pg_backend_pid() AND xact_start IS NOT NULL",
            )
            .fetch_one(&self.pool)
            .await
            .expect("activity");
            self.open_during_reads.lock().expect("lock").push(open);
            return false;
        }
        self.stalled_reads.fetch_add(1, AtomicOrdering::SeqCst);
        self.release
            .subscribe()
            .wait_for(|released| *released)
            .await
            .expect("release");
        true
    }
}

impl HomeserverListingClient for StallingHomeserver {
    fn fetch_listing<'a>(
        &'a self,
        seller_pubky: &'a str,
        listing_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = HomeserverFetchOutcome> + Send + 'a>> {
        CommandMirrorHomeserver.fetch_listing(seller_pubky, listing_id)
    }

    fn fetch_listing_raw<'a>(
        &'a self,
        seller_pubky: &'a str,
        listing_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = HomeserverRawFetchOutcome> + Send + 'a>> {
        Box::pin(async move {
            if self.stall_if_named(seller_pubky).await {
                return HomeserverRawFetchOutcome::Unavailable;
            }
            CommandMirrorHomeserver
                .fetch_listing_raw(seller_pubky, listing_id)
                .await
        })
    }

    fn fetch_drop<'a>(
        &'a self,
        seller_pubky: &'a str,
        drop_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = HomeserverFetchOutcome> + Send + 'a>> {
        Box::pin(async move {
            if self.stall_if_named(seller_pubky).await {
                return HomeserverFetchOutcome::Unavailable;
            }
            CommandMirrorHomeserver
                .fetch_drop(seller_pubky, drop_id)
                .await
        })
    }

    fn fetch_shop<'a>(
        &'a self,
        seller_pubky: &'a str,
    ) -> Pin<Box<dyn Future<Output = HomeserverFetchOutcome> + Send + 'a>> {
        Box::pin(async move {
            self.stall_if_named(seller_pubky).await;
            HomeserverFetchOutcome::NotFound
        })
    }
}

async fn bind_attempt(pool: &PgPool, order_id: &str) -> i32 {
    sqlx::query_scalar("SELECT paykit_bind_attempt FROM orders WHERE id = $1::uuid")
        .bind(order_id)
        .fetch_one(pool)
        .await
        .expect("order row")
}

/// `drop.sync` and the offer commands read a seller's homeserver for any
/// signed-in actor, for any key. With more of them stalled on one seller's
/// homeserver than the database pool has connections, a payment-method
/// bind on another seller's order still runs to completion: those reads
/// hold no connection, permit or lock, and the bind reads its own seller's
/// terms before its transaction, never while Paykit is called.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn stalled_reads_anyone_can_send_never_hold_up_a_bind(pool: PgPool) {
    let (app, paykit) = test_app_with_payments(pool.clone()).await;
    let homeserver = Arc::new(StallingHomeserver {
        pool,
        stalled_seller: std::sync::Mutex::new(String::new()),
        release: watch::channel(false).0,
        stalled_reads: AtomicUsize::new(0),
        open_during_reads: std::sync::Mutex::new(Vec::new()),
    });
    let state = app.state.clone().with_homeserver(Some(homeserver.clone()));
    let app = Arc::new(TestApp {
        router: build_router(state.clone()),
        pool: app.pool,
        clock: app.clock,
        state,
    });
    let pool_size = app.pool.options().get_max_connections() as usize;
    let stalled_seller = new_actor(&app).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let (status, body) = execute(
        &app,
        &stalled_seller.token,
        &register_command(&stalled_seller.pubky, 100),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "register: {body}");
    enable_bitcoin(&app, &paykit, &seller).await;
    let order = create_sat_order(&app, &seller, &buyer).await;
    *homeserver.stalled_seller.lock().expect("lock") = stalled_seller.pubky.clone();

    // Strangers sync the stalled seller's drop and make offers on its
    // listing: more stalled reads than the pool has connections.
    let senders = pool_size + 4;
    let mut stalled = Vec::new();
    for n in 0..senders as u64 {
        let stranger = new_actor(&app).await;
        let mut offer = create_offer_command(&stalled_seller.pubky, 1);
        offer["command_id"] = json!(indexed_command_id(0x7100, n));
        for command in [
            sync_drop_command(&stalled_seller.pubky, "winter_drop", 0x7200 + n),
            offer,
        ] {
            let (app, token) = (app.clone(), stranger.token.clone());
            stalled.push(tokio::spawn(async move {
                execute(&app, &token, &command).await
            }));
        }
    }
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while homeserver.stalled_reads.load(AtomicOrdering::SeqCst) < 2 * senders {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("every stalled command reads the homeserver");
    homeserver.open_during_reads.lock().expect("lock").clear();

    let attempts = bind_attempt(&app.pool, &order.order_id).await;
    let (status, body) = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        bind_method(&app, &buyer.token, &order.order_id, "bitcoin"),
    )
    .await
    .expect("the bind does not wait on the stalled homeserver");
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(bind_attempt(&app.pool, &order.order_id).await, attempts + 1);
    let open = homeserver.open_during_reads.lock().expect("lock").clone();
    assert!(!open.is_empty(), "the bind read its seller's terms");
    assert!(
        open.iter().all(|open| *open == 0),
        "the bind's reads ran with no transaction open: {open:?}"
    );
    assert_eq!(
        homeserver.stalled_reads.load(AtomicOrdering::SeqCst),
        2 * senders
    );

    // Released, every stalled command finishes on its own terms.
    homeserver.release.send_replace(true);
    for task in stalled {
        let (status, body) = task.await.expect("stalled command");
        assert!(
            status == StatusCode::OK || status == StatusCode::SERVICE_UNAVAILABLE,
            "{status}: {body}"
        );
    }
}
