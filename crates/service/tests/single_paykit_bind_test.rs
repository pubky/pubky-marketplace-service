//! One Paykit bind (`paykit`) for every asset a seller accepts: the request
//! the service sends, the offer it records, settlement on the rail the buyer
//! actually paid, USDT finality gating physical fulfilment, both rails paid,
//! and the compatibility rules (rc16 upstream, fork, legacy `bitcoin` bind).
//!
//! The Marketplace status bodies built here have the shape of the bodies
//! captured from paykit-server (`usdt_arbitrum` with `observed_amount`,
//! `accepted_assets`, `payment_amounts` as digit strings, `paid_asset`), with
//! this order's amounts; `single_paykit_captured_test.rs` replays the
//! captured bodies themselves, byte for byte.

mod common;

use axum::http::StatusCode;
use chrono::{DateTime, Duration, SecondsFormat, Utc};
use common::fx_feed::{fx_body, FakeFxFeed};
use common::lock_order::{hold_order_row, wait_until_blocked_by};
use common::paykit_review::{
    auction_winning_order, create_sat_order, delivered_notifications, enable_bitcoin, poll_now,
    resolve_call,
};
use common::*;
use marketplace_service::bitcoin_review::{watch_manual_reviews, MANUAL_REVIEW_INACTIVITY_DAYS};
use marketplace_service::clock::Clock;
use marketplace_service::config::{Config, PaymentConfirmation};
use marketplace_service::expiry::expire_due_reservations;
use marketplace_service::locks::LocksRuntime;
use marketplace_service::paykit_attempts::{
    list_needs_review, resolve_needs_review, ListedEntry, NeedsReview, ReviewOutcome,
};
use marketplace_service::payment_attempt::{MarketplaceAssets, MarketplaceContract};
use marketplace_service::payments::{
    attempt_reference, PaykitApi, PaykitClient, PaykitDeliveryState, PaykitStatusOutcome,
    PaykitStatusSource, PaymentsRuntime,
};
use marketplace_service::workers::{
    drain_outbox, escalate_stale_usdt_finality, expire_due_payment_windows,
    verify_due_paykit_payments,
};
use serde_json::{json, Value};
use sqlx::PgPool;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;
use uuid::Uuid;

const RATE: &str = "77197";
const TOTAL_CENTS: u64 = 13_700;
/// What an underpaid USDT leg (`usdt_leg` unmatched) actually sent: one USDT short.
const UNDERPAID_CENTS: u64 = TOTAL_CENTS - 100;
const TOTAL_USDT_UNITS: u64 = 137_000_000;
const TX_HASH: &str = "0x9f2c9f2c9f2c9f2c9f2c9f2c9f2c9f2c9f2c9f2c9f2c9f2c9f2c9f2c9f2c9f2c";
const PAYMENT_ADDRESS: &str = "0xd8da6bf26964af9d7eed9e03e53415d37aa96045";
const ZERO_ADDRESS: &str = "0x0000000000000000000000000000000000000000";
const BTC_TXID: &str = "00000000000000000000000000000000000000000000000000000000000000a1";

fn quoted_sats() -> u64 {
    (u128::from(TOTAL_CENTS) * 100_000_000).div_ceil(100 * 77_197) as u64
}

fn config(usdt_flag: bool, multi_asset: bool, usdt_listed: bool) -> Config {
    let mut config = Config::for_tests();
    config.usdt_payments_enabled = usdt_flag;
    if multi_asset {
        config.paykit_marketplace_contract = MarketplaceContract::MultiAsset;
    }
    if usdt_listed {
        config.paykit_marketplace_assets =
            MarketplaceAssets::parse(Some("BTC,USDT"), PaykitApi::Upstream).expect("assets parse");
    }
    config
}

struct Fixture {
    app: TestApp,
    paykit: FakePaykit,
    fx: FakeFxFeed,
    seller: TestActor,
    buyer: TestActor,
}

struct Setup {
    api: PaykitApi,
    usdt_flag: bool,
    /// The deployed paykit-server speaks the multi-asset contract.
    multi_asset: bool,
    /// The deployment lists USDT in `PAYKIT_MARKETPLACE_ASSETS`.
    usdt_listed: bool,
    consent: bool,
    receivable: &'static [&'static str],
    usd_listing: bool,
}

impl Setup {
    /// The deployment this change targets: upstream rc17, USDT on, a seller
    /// who accepts both assets.
    fn both() -> Self {
        Self {
            api: PaykitApi::Upstream,
            usdt_flag: true,
            multi_asset: true,
            usdt_listed: true,
            consent: true,
            receivable: &["BTC", "USDT"],
            usd_listing: true,
        }
    }
}

async fn seed_fx_samples(pool: &PgPool, now: DateTime<Utc>) {
    for back in 0..3_i64 {
        let accepted = now - Duration::seconds(60 * back);
        let bucket_ts = accepted.timestamp() - accepted.timestamp().rem_euclid(60);
        let bucket = DateTime::from_timestamp(bucket_ts, 0).expect("valid bucket");
        sqlx::query(
            "INSERT INTO fx_rate_samples \
             (currency, rate, fetched_at, accepted_at, sample_bucket, source) \
             VALUES ('USD', $1::numeric, $2, $2, $3, 'blocktank') \
             ON CONFLICT DO NOTHING",
        )
        .bind(RATE)
        .bind(accepted)
        .bind(bucket)
        .execute(pool)
        .await
        .expect("seed fx sample");
    }
}

async fn put_config(app: &TestApp, token: &str, body: Value) {
    let (status, response) = send(
        app.router.clone(),
        "PUT",
        "/v0/sellers/me/payment-config",
        Some(token),
        &body,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "config put failed: {response}");
}

async fn fixture(pool: PgPool, setup: Setup) -> Fixture {
    fixture_confirmed_by(pool, setup, PaymentConfirmation::Automatic).await
}

async fn fixture_confirmed_by(
    pool: PgPool,
    setup: Setup,
    payment_confirmation: PaymentConfirmation,
) -> Fixture {
    let mut config = config(setup.usdt_flag, setup.multi_asset, setup.usdt_listed);
    config.payment_confirmation = payment_confirmation;
    let (app, paykit, fx) = test_app_with_paykit_fx_config(pool.clone(), config, setup.api).await;
    if setup.multi_asset {
        paykit.use_multi_asset_contract();
    }
    paykit.set_usd_per_btc(77_197);
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let mut rails = json!({ "bitcoin_enabled": true });
    if setup.usdt_flag {
        rails["usdt_enabled"] = json!(setup.consent);
    }
    put_config(&app, &seller.token, rails).await;
    paykit.set_claimed(&seller.pubky);
    paykit.set_receivable(&seller.pubky, setup.receivable);
    if setup.usd_listing {
        let (status, body) =
            execute(&app, &seller.token, &register_command(&seller.pubky, 40)).await;
        assert_eq!(status, StatusCode::OK, "register failed: {body}");
    }
    if setup.api == PaykitApi::Upstream {
        let now = app.clock.now();
        fx.set_body(fx_body(RATE, now.timestamp_millis()));
        seed_fx_samples(&pool, now).await;
    }
    Fixture {
        app,
        paykit,
        fx,
        seller,
        buyer,
    }
}

async fn checkout_usd(f: &Fixture) -> PendingOrder {
    let revision: i64 =
        sqlx::query_scalar("SELECT server_revision FROM listings WHERE aggregate_id = $1")
            .bind(format!("listing:{}_boots_01", f.seller.pubky))
            .fetch_one(&f.app.pool)
            .await
            .expect("listing row");
    let mut checkout = checkout_command_with_id(&f.seller.pubky, &Uuid::new_v4().to_string());
    checkout["payload"]["lines"][0]["expected_revision"] = json!(revision);
    let (status, body) = execute(&f.app, &f.buyer.token, &checkout).await;
    assert_eq!(status, StatusCode::OK, "checkout failed: {body}");
    PendingOrder {
        order_id: body["result"]["orders"][0]["id"]
            .as_str()
            .expect("order id")
            .to_string(),
        payment_id: body["result"]["payments"][0]["id"]
            .as_str()
            .expect("payment id")
            .to_string(),
    }
}

async fn bind(f: &Fixture, order_id: &str, method: &str) -> (StatusCode, Value) {
    send(
        f.app.router.clone(),
        "POST",
        &format!("/v0/orders/{order_id}/payment-method"),
        Some(&f.buyer.token),
        &json!({ "method": method }),
    )
    .await
}

async fn drain(f: &Fixture) {
    let client = f
        .app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref());
    drain_outbox(&f.app.pool, client, f.app.clock.now(), 30)
        .await
        .expect("outbox drains");
}

async fn read_order(f: &Fixture, token: &str, order_id: &str) -> Value {
    let (status, body) = send(
        f.app.router.clone(),
        "GET",
        &format!("/v1/orders/{order_id}"),
        Some(token),
        &Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "order read failed: {body}");
    body
}

fn uuid(id: &str) -> Uuid {
    Uuid::parse_str(id).expect("uuid")
}

fn prepare_body(paykit: &FakePaykit) -> Value {
    paykit
        .calls()
        .into_iter()
        .rev()
        .find(|call| call.path == "/marketplace/payment-requests/prepare")
        .expect("a prepare call")
        .body
}

#[derive(Debug, sqlx::FromRow)]
struct OrderFacts {
    state: String,
    payment_method: Option<String>,
    paykit_invoice_id: Option<Uuid>,
    paykit_asset: Option<String>,
    paykit_amount_minor: Option<i64>,
    paykit_total_sats: Option<i64>,
    paykit_request_state: Option<String>,
    paykit_expires_at: Option<DateTime<Utc>>,
    bitcoin_quoted_sats: Option<i64>,
    payment_asset: Option<String>,
    payment_finality: Option<String>,
    paykit_second_rail_at: Option<DateTime<Utc>>,
    revision: i64,
}

async fn facts(pool: &PgPool, order_id: &str) -> OrderFacts {
    sqlx::query_as(
        "SELECT state, payment_method, paykit_invoice_id, paykit_asset, paykit_amount_minor, \
         paykit_total_sats, paykit_request_state, paykit_expires_at, bitcoin_quoted_sats, \
         payment_asset, payment_finality, paykit_second_rail_at, revision \
         FROM orders WHERE id = $1",
    )
    .bind(uuid(order_id))
    .fetch_one(pool)
    .await
    .expect("order row")
}

async fn payment_row(pool: &PgPool, order_id: &str) -> (String, i64, String, i32, Option<String>) {
    sqlx::query_as(
        "SELECT state, amount_minor, currency, exponent, review_reason FROM payments \
         WHERE order_id = $1",
    )
    .bind(uuid(order_id))
    .fetch_one(pool)
    .await
    .expect("payment row")
}

async fn count(pool: &PgPool, sql: &str, order_id: &str) -> i64 {
    sqlx::query_scalar(sql)
        .bind(uuid(order_id))
        .fetch_one(pool)
        .await
        .expect("count")
}

/// A USDT leg; an unmatched one is really short, by one USDT.
fn usdt_leg(confirmations: u32, matched: bool, on_time: bool, finalized: bool) -> Value {
    let observed = if matched {
        TOTAL_USDT_UNITS
    } else {
        TOTAL_USDT_UNITS - 1_000_000
    };
    json!({
        "tx_hash": TX_HASH,
        "observed_amount": observed.to_string(),
        "confirmations": confirmations,
        "amount_matched": matched,
        "paid_on_time": on_time,
        "finalized": finalized,
    })
}

fn bitcoin_leg(confirmations: u32, matched: bool) -> Value {
    json!({
        "txid": BTC_TXID,
        "observed_sats": quoted_sats(),
        "confirmations": confirmations,
        "amount_matched": matched,
        "paid_on_time": true,
    })
}

struct StatusSpec {
    payment_state: &'static str,
    bitcoin: Option<Value>,
    usdt: Option<Value>,
    paid_asset: Option<&'static str>,
}

/// A Marketplace status body in the multi-asset contract's shape, for an
/// active invoice offering both assets.
fn status_body(invoice: Uuid, deadline: DateTime<Utc>, spec: StatusSpec) -> Value {
    json!({
        "invoice_id": invoice,
        "state": "active",
        "proposal_delivery_state": "delivered",
        "request_state": "accepted",
        "payment_state": spec.payment_state,
        "activated_at": (deadline - Duration::minutes(30)).to_rfc3339_opts(SecondsFormat::Micros, true),
        "payment_deadline": deadline.to_rfc3339_opts(SecondsFormat::Micros, true),
        "bitcoin": spec.bitcoin,
        "usdt_arbitrum": spec.usdt,
        "accepted_assets": ["BTC", "USDT"],
        "payment_amounts": {
            "BTC": quoted_sats().to_string(),
            "USDT": TOTAL_USDT_UNITS.to_string(),
        },
        "paid_asset": spec.paid_asset,
        "outcome": null,
        "resolved_at": null,
    })
}

fn usdt_status(invoice: Uuid, deadline: DateTime<Utc>, usdt: Value) -> Value {
    status_body(
        invoice,
        deadline,
        StatusSpec {
            payment_state: "confirmed",
            bitcoin: None,
            usdt: Some(usdt),
            paid_asset: Some("USDT"),
        },
    )
}

fn nothing_observed(invoice: Uuid, deadline: DateTime<Utc>) -> Value {
    status_body(
        invoice,
        deadline,
        StatusSpec {
            payment_state: "undetected",
            bitcoin: None,
            usdt: None,
            paid_asset: None,
        },
    )
}

struct Active {
    order: PendingOrder,
    invoice: Uuid,
    deadline: DateTime<Utc>,
}

/// A `paykit` order bound and activated at paykit-server, ready to poll.
async fn active_order(f: &Fixture) -> Active {
    let order = checkout_usd(f).await;
    let (status, body) = bind(f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "paykit bind failed: {body}");
    drain(f).await;
    let facts = facts(&f.app.pool, &order.order_id).await;
    assert_eq!(facts.paykit_request_state.as_deref(), Some("pending"));
    Active {
        invoice: facts.paykit_invoice_id.expect("invoice pinned"),
        deadline: facts.paykit_expires_at.expect("deadline pinned"),
        order,
    }
}

/// The same for the winner of a test's n-th auction, whose item is held by the
/// reservation. It offers as much USDT as the other orders.
async fn active_auction_order(f: &Fixture, n: u64) -> Active {
    let pool = &f.app.pool;
    let (order_id, _) = auction_winning_order(&f.app, &f.seller, &f.buyer, n).await;
    let now = f.app.clock.now();
    f.fx.set_body(fx_body(RATE, now.timestamp_millis()));
    seed_fx_samples(pool, now).await;
    let (status, body) = send(
        f.app.router.clone(),
        "POST",
        &format!("/v0/orders/{order_id}/payment-method"),
        Some(&f.buyer.token),
        &json!({
            "method": "paykit",
            "delivery_address_envelope": {
                "key_id": TEST_DELIVERY_KEY_ID,
                "envelope": test_envelope(1),
            },
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    drain(f).await;
    sqlx::query(
        "UPDATE orders SET paykit_payment_amounts = \
         jsonb_set(paykit_payment_amounts, '{USDT}', to_jsonb($2::bigint)) WHERE id = $1",
    )
    .bind(uuid(&order_id))
    .bind(i64::try_from(TOTAL_USDT_UNITS).expect("units"))
    .execute(pool)
    .await
    .expect("offered USDT");
    let bound = facts(pool, &order_id).await;
    let payment_id = sqlx::query_scalar("SELECT id::text FROM payments WHERE order_id = $1")
        .bind(uuid(&order_id))
        .fetch_one(pool)
        .await
        .expect("payment row");
    Active {
        invoice: bound.paykit_invoice_id.expect("invoice pinned"),
        deadline: bound.paykit_expires_at.expect("deadline pinned"),
        order: PendingOrder {
            order_id,
            payment_id,
        },
    }
}

/// The poll instant for the n-th poll of a test: every call is past the
/// previous call's poll interval.
fn at(n: i64) -> DateTime<Utc> {
    Utc::now() + Duration::seconds(300 * n)
}

fn ship(order_id: &str, revision: i64, number: u64) -> Value {
    order_command(
        "fulfillment.ship",
        order_id,
        revision,
        json!({ "carrier": "Sandbox Post", "tracking_number": "TRACK-1" }),
        number,
    )
}

// ---------------------------------------------------------------------------
// The request the service sends and the offer it records
// ---------------------------------------------------------------------------

/// The entry as the listing gives it now, without a version if none waits there.
async fn listed_entry(pool: &PgPool, order_id: Uuid, invoice_id: Uuid) -> ListedEntry {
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
async fn the_paykit_bind_sends_the_denomination_and_records_every_offered_asset(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let order = checkout_usd(&f).await;
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");

    let prepare = prepare_body(&f.paykit);
    assert_eq!(prepare["amount"], json!(TOTAL_CENTS.to_string()));
    assert_eq!(prepare["asset"], json!("USD"));
    assert_eq!(
        prepare["description"],
        json!(format!("Pubky Shop order {}", &order.order_id[..8])),
        "the multi-asset request is labelled like the legacy one"
    );
    assert!(
        prepare.get("accepted_assets").is_none(),
        "a seller that takes both assets is never narrowed: {prepare}"
    );
    assert!(prepare.get("amount_sats").is_none(), "{prepare}");

    let view = &body["order"];
    assert_eq!(view["payment_method"], json!("paykit"));
    assert_eq!(view["accepted_assets"], json!(["BTC", "USDT"]));
    assert_eq!(
        view["payment_amounts"],
        json!({ "BTC": quoted_sats(), "USDT": TOTAL_USDT_UNITS })
    );
    assert!(
        view.get("payment_asset").is_none() && view.get("payment_finality").is_none(),
        "nothing is paid yet: {view}"
    );
    assert_eq!(view["paykit_total_sats"], json!(quoted_sats()));

    let stored = facts(&pool, &order.order_id).await;
    assert_eq!(stored.paykit_asset.as_deref(), Some("USD"));
    assert_eq!(stored.paykit_amount_minor, Some(TOTAL_CENTS as i64));
    assert_eq!(stored.bitcoin_quoted_sats, Some(quoted_sats() as i64));
    let payment = payment_row(&pool, &order.order_id).await;
    assert_eq!(
        (payment.1, payment.2.as_str(), payment.3),
        (quoted_sats() as i64, "SAT", 0)
    );

    drain(&f).await;
    let activate = f
        .paykit
        .calls()
        .into_iter()
        .find(|call| call.path == "/marketplace/payment-requests/activate")
        .expect("activation sent");
    assert_eq!(activate.body["amount"], json!(TOTAL_CENTS.to_string()));
    assert_eq!(activate.body["asset"], json!("USD"));
    assert!(
        activate.body.get("total_sats").is_none(),
        "{}",
        activate.body
    );
    let stored = facts(&pool, &order.order_id).await;
    assert_eq!(stored.paykit_request_state.as_deref(), Some("pending"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn the_seller_consent_and_the_flag_narrow_the_request_to_bitcoin(pool: PgPool) {
    for (usdt_flag, consent) in [(true, false), (false, false)] {
        let f = fixture(
            pool.clone(),
            Setup {
                usdt_flag,
                consent,
                ..Setup::both()
            },
        )
        .await;
        let order = checkout_usd(&f).await;
        let (status, body) = bind(&f, &order.order_id, "paykit").await;
        assert_eq!(status, StatusCode::OK, "bind failed: {body}");
        assert_eq!(
            prepare_body(&f.paykit)["accepted_assets"],
            json!(["BTC"]),
            "flag {usdt_flag}, consent {consent}"
        );
        assert_eq!(body["order"]["accepted_assets"], json!(["BTC"]));
        assert_eq!(
            body["order"]["payment_amounts"],
            json!({ "BTC": quoted_sats() })
        );
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_seller_without_a_usdt_address_offers_bitcoin_only(pool: PgPool) {
    let f = fixture(
        pool.clone(),
        Setup {
            receivable: &["BTC"],
            ..Setup::both()
        },
    )
    .await;
    let order = checkout_usd(&f).await;
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");
    assert!(prepare_body(&f.paykit).get("accepted_assets").is_none());
    assert_eq!(body["order"]["accepted_assets"], json!(["BTC"]));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_unreadable_fx_feed_refuses_dual_rail_and_bitcoin_only_binds_without_demoting_to_usdt(
    pool: PgPool,
) {
    // Dual-rail seller (BTC + USDT): FX unavailability refuses cleanly instead
    // of silently stripping Bitcoin to push buyers onto USDT.
    let f = fixture(pool.clone(), Setup::both()).await;
    f.fx.set_status(500);
    let order = checkout_usd(&f).await;
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("fx_reference_unavailable"));
    assert!(
        f.paykit
            .calls()
            .iter()
            .all(|call| !call.path.starts_with("/marketplace/payment-requests")),
        "no USDT-only Paykit request left the process"
    );
    assert_eq!(facts(&pool, &order.order_id).await.payment_method, None);

    // Bitcoin-only seller: same refusal.
    let g = fixture(
        pool.clone(),
        Setup {
            consent: false,
            ..Setup::both()
        },
    )
    .await;
    g.fx.set_status(500);
    let order = checkout_usd(&g).await;
    let (status, body) = bind(&g, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("fx_reference_unavailable"));
    assert!(
        g.paykit
            .calls()
            .iter()
            .all(|call| !call.path.starts_with("/marketplace/payment-requests")),
        "no request left the process"
    );
    assert_eq!(facts(&pool, &order.order_id).await.payment_method, None);

    // USDT-only seller on a USD order: needs no FX rate at parity, still binds.
    let h = fixture(pool.clone(), Setup::both()).await;
    put_config(
        &h.app,
        &h.seller.token,
        json!({ "bitcoin_enabled": false, "usdt_enabled": true }),
    )
    .await;
    h.fx.set_status(500);
    let order = checkout_usd(&h).await;
    let (status, body) = bind(&h, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");
    assert_eq!(prepare_body(&h.paykit)["accepted_assets"], json!(["USDT"]));
    let view = &body["order"];
    assert_eq!(view["accepted_assets"], json!(["USDT"]));
    assert_eq!(view["payment_amounts"], json!({ "USDT": TOTAL_USDT_UNITS }));
    assert!(view["paykit_total_sats"].is_null(), "{view}");
    let stored = facts(&pool, &order.order_id).await;
    assert_eq!(
        stored.bitcoin_quoted_sats, None,
        "no Bitcoin quote is pinned"
    );
    let payment = payment_row(&pool, &order.order_id).await;
    assert_eq!(
        (payment.1, payment.2.as_str(), payment.3),
        (TOTAL_USDT_UNITS as i64, "USDT", 6),
        "a USDT-only request types its payment in USDT0"
    );
    drain(&h).await;
    assert_eq!(
        facts(&pool, &order.order_id)
            .await
            .paykit_request_state
            .as_deref(),
        Some("pending"),
        "a USDT-only request activates by its denomination"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn dual_rail_fiat_orders_below_1000_sats_and_above_one_btc_keep_bitcoin_and_usdt(
    pool: PgPool,
) {
    let f = fixture(pool.clone(), Setup::both()).await;
    for (unit_cents, expected_sats) in [
        // $0.10 at $77,197/BTC = 130 sats (below the removed 1,000-sat floor).
        (
            10_i64,
            (10_u128 * 100_000_000).div_ceil(100 * 77_197) as u64,
        ),
        // $200,000.00 at $77,197/BTC = 259,077,426 sats (> 2.59 BTC, above the removed 1.0 BTC cap).
        (
            20_000_000_i64,
            (20_000_000_u128 * 100_000_000).div_ceil(100 * 77_197) as u64,
        ),
    ] {
        let seller = new_actor(&f.app).await;
        put_config(
            &f.app,
            &seller.token,
            json!({ "bitcoin_enabled": true, "usdt_enabled": true }),
        )
        .await;
        f.paykit.set_claimed(&seller.pubky);
        f.paykit.set_receivable(&seller.pubky, &["BTC", "USDT"]);
        let mut register = register_command(&seller.pubky, 5);
        register["command_id"] = json!(Uuid::new_v4().to_string());
        register["payload"]["unit_price"] =
            json!({ "amount_minor": unit_cents, "currency": "USD", "exponent": 2 });
        register["payload"]["shipping_minor"] = json!(0);
        let (status, body) = execute(&f.app, &seller.token, &register).await;
        assert_eq!(status, StatusCode::OK, "register: {body}");

        let mut checkout = checkout_command_with_id(&seller.pubky, &Uuid::new_v4().to_string());
        checkout["payload"]["lines"][0]["expected_revision"] = json!(1);
        let (status, body) = execute(&f.app, &f.buyer.token, &checkout).await;
        assert_eq!(status, StatusCode::OK, "checkout: {body}");
        let order_id = body["result"]["orders"][0]["id"]
            .as_str()
            .expect("order id")
            .to_string();

        let (status, body) = bind(&f, &order_id, "paykit").await;
        assert_eq!(status, StatusCode::OK, "unit_cents={unit_cents}: {body}");
        assert_eq!(
            body["order"]["accepted_assets"],
            json!(["BTC", "USDT"]),
            "Bitcoin must stay offered alongside USDT"
        );
        assert_eq!(
            body["order"]["payment_amounts"]["BTC"],
            json!(expected_sats)
        );
        assert_eq!(
            body["order"]["payment_amounts"]["USDT"],
            json!(unit_cents as u64 * 10_000)
        );
        assert_eq!(
            facts(&pool, &order_id).await.bitcoin_quoted_sats,
            Some(expected_sats as i64)
        );
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn usdt_only_sat_order_overflowing_i64_usdt_units_rolls_back_and_voids(pool: PgPool) {
    let f = sat_fixture(pool.clone(), Setup::both()).await;
    put_config(
        &f.app,
        &f.seller.token,
        json!({ "bitcoin_enabled": false, "usdt_enabled": true }),
    )
    .await;
    let now = f.app.clock.now();
    // Rate 200 USD/BTC: 4,611,686,018,427,387,904 sats * 200 / 100 = i64::MAX + 1 USDT0 units.
    sqlx::query("DELETE FROM fx_rate_samples")
        .execute(&pool)
        .await
        .expect("clear samples");
    for back in 0..3_i64 {
        let accepted = now - Duration::seconds(60 * back);
        let bucket_ts = accepted.timestamp() - accepted.timestamp().rem_euclid(60);
        let bucket = DateTime::from_timestamp(bucket_ts, 0).expect("bucket");
        sqlx::query(
            "INSERT INTO fx_rate_samples \
             (currency, rate, fetched_at, accepted_at, sample_bucket, source) \
             VALUES ('USD', 200, $1, $1, $2, 'blocktank')",
        )
        .bind(accepted)
        .bind(bucket)
        .execute(&pool)
        .await
        .expect("seed 200 USD/BTC");
    }
    f.fx.set_body(fx_body("200", now.timestamp_millis()));
    f.paykit.set_usd_per_btc(200);

    let order = create_sat_order(&f.app, &f.seller, &f.buyer).await;
    let overflowing_sats: i64 = (i64::MAX / 2) + 1;
    sqlx::query(
        "UPDATE orders SET subtotal_minor = $2, shipping_minor = 0, total_minor = $2 WHERE id = $1",
    )
    .bind(uuid(&order.order_id))
    .bind(overflowing_sats)
    .execute(&pool)
    .await
    .expect("set large sat total");

    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("fx_reference_unavailable"));
    assert_eq!(facts(&pool, &order.order_id).await.payment_method, None);
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(
        f.paykit
            .calls()
            .iter()
            .any(|call| call.path == "/marketplace/payment-requests/void"),
        "prepared upstream invoice exceeding i64 USDT0 units must be courtesy-voided"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_seller_who_takes_only_usdt_is_offered_a_usdt_only_request(pool: PgPool) {
    let f = fixture(
        pool.clone(),
        Setup {
            receivable: &["BTC", "USDT"],
            ..Setup::both()
        },
    )
    .await;
    put_config(
        &f.app,
        &f.seller.token,
        json!({ "bitcoin_enabled": false, "usdt_enabled": true }),
    )
    .await;
    let order = checkout_usd(&f).await;
    let unbound = read_order(&f, &f.buyer.token, &order.order_id).await;
    assert_eq!(
        unbound["next_actor"],
        json!("buyer"),
        "the seller has a rail"
    );
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");
    assert_eq!(
        prepare_body(&f.paykit)["accepted_assets"],
        json!(["USDT"]),
        "the Bitcoin switch is off, so Bitcoin is never requested"
    );
    assert_eq!(f.fx.fetch_count(), 0, "no Bitcoin leg, no FX quote");
    let view = &body["order"];
    assert_eq!(view["accepted_assets"], json!(["USDT"]));
    assert_eq!(view["payment_amounts"], json!({ "USDT": TOTAL_USDT_UNITS }));

    // A legacy Bitcoin bind of the same seller is refused: the switch is off.
    let other = checkout_usd(&f).await;
    let (status, body) = bind(&f, &other.order_id, "bitcoin").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("method_unavailable"));

    // With the consent off as well, Paykit is not available at all.
    put_config(
        &f.app,
        &f.seller.token,
        json!({ "bitcoin_enabled": false, "usdt_enabled": false }),
    )
    .await;
    let third = checkout_usd(&f).await;
    let (status, body) = bind(&f, &third.order_id, "paykit").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("method_unavailable"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_bitcoin_amount_far_from_the_service_quote_is_refused_and_voided(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    f.paykit.set_usd_per_btc(40_000);
    let order = checkout_usd(&f).await;
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("fx_deviation_exceeded"));
    let stored = facts(&pool, &order.order_id).await;
    assert_eq!(stored.payment_method, None);
    assert_eq!(stored.paykit_invoice_id, None);
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(
        f.paykit
            .calls()
            .iter()
            .any(|call| call.path == "/marketplace/payment-requests/void"),
        "the prepared invoice is voided"
    );
}

fn usdt_units_for(sats: u64) -> u64 {
    (u128::from(sats) * 77_197).div_ceil(100) as u64
}

async fn sat_fixture(pool: PgPool, setup: Setup) -> Fixture {
    fixture(
        pool,
        Setup {
            usd_listing: false,
            ..setup
        },
    )
    .await
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_bitcoin_priced_order_offers_every_rail_the_seller_enabled(pool: PgPool) {
    let f = sat_fixture(pool.clone(), Setup::both()).await;
    let order = create_sat_order(&f.app, &f.seller, &f.buyer).await;
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");
    let prepare = prepare_body(&f.paykit);
    assert_eq!(prepare["asset"], json!("BTC"));
    assert!(prepare.get("accepted_assets").is_none(), "{prepare}");
    let stored = facts(&pool, &order.order_id).await;
    assert_eq!(stored.paykit_asset.as_deref(), Some("BTC"));
    assert_eq!(
        stored.paykit_amount_minor, stored.paykit_total_sats,
        "no conversion: the request amount is the Bitcoin amount"
    );
    let sats = stored.paykit_total_sats.expect("sats") as u64;
    assert_eq!(prepare["amount"], json!(sats.to_string()));
    assert_eq!(body["order"]["accepted_assets"], json!(["BTC", "USDT"]));
    assert_eq!(
        body["order"]["payment_amounts"],
        json!({ "BTC": sats, "USDT": usdt_units_for(sats) }),
        "the USDT amount is paykit-server's fixed rate, checked against the service's"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_bitcoin_priced_order_narrows_when_usdt_cannot_be_checked(pool: PgPool) {
    // No readable rate: USDT cannot be checked, so Bitcoin alone is offered.
    let f = sat_fixture(pool.clone(), Setup::both()).await;
    f.fx.set_status(500);
    let order = create_sat_order(&f.app, &f.seller, &f.buyer).await;
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");
    assert_eq!(prepare_body(&f.paykit)["accepted_assets"], json!(["BTC"]));
    assert_eq!(body["order"]["accepted_assets"], json!(["BTC"]));

    // A seller who takes only USDT has nothing left without a rate.
    let g = sat_fixture(pool.clone(), Setup::both()).await;
    put_config(
        &g.app,
        &g.seller.token,
        json!({ "bitcoin_enabled": false, "usdt_enabled": true }),
    )
    .await;
    g.fx.set_status(500);
    let order = create_sat_order(&g.app, &g.seller, &g.buyer).await;
    let (status, body) = bind(&g, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("fx_reference_unavailable"));
    assert_eq!(facts(&pool, &order.order_id).await.payment_method, None);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_bitcoin_priced_usdt_only_seller_is_offered_usdt_at_the_checked_rate(pool: PgPool) {
    let f = sat_fixture(pool.clone(), Setup::both()).await;
    put_config(
        &f.app,
        &f.seller.token,
        json!({ "bitcoin_enabled": false, "usdt_enabled": true }),
    )
    .await;
    let order = create_sat_order(&f.app, &f.seller, &f.buyer).await;
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");
    assert_eq!(prepare_body(&f.paykit)["accepted_assets"], json!(["USDT"]));
    let view = &body["order"];
    assert_eq!(view["accepted_assets"], json!(["USDT"]));
    assert!(view["paykit_total_sats"].is_null(), "{view}");
    let units = view["payment_amounts"]["USDT"]
        .as_u64()
        .expect("USDT amount");
    let payment = payment_row(&pool, &order.order_id).await;
    assert_eq!(
        (payment.1, payment.2.as_str(), payment.3),
        (units as i64, "USDT", 6)
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_usdt_amount_far_from_the_service_rate_is_refused_on_a_bitcoin_priced_order(
    pool: PgPool,
) {
    let f = sat_fixture(pool.clone(), Setup::both()).await;
    f.paykit.set_usd_per_btc(40_000);
    let order = create_sat_order(&f.app, &f.seller, &f.buyer).await;
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("fx_deviation_exceeded"));
    assert_eq!(facts(&pool, &order.order_id).await.payment_method, None);
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(
        f.paykit
            .calls()
            .iter()
            .any(|call| call.path == "/marketplace/payment-requests/void"),
        "the prepared invoice is voided"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_usdt_refund_of_a_bitcoin_priced_order_is_recorded_in_usdt_units(pool: PgPool) {
    let f = sat_fixture(pool.clone(), Setup::both()).await;
    let order = create_sat_order(&f.app, &f.seller, &f.buyer).await;
    let order_id = order.order_id.clone();
    let (status, body) = bind(&f, &order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    drain(&f).await;
    let stored = facts(&pool, &order_id).await;
    let invoice = stored.paykit_invoice_id.expect("invoice");
    let deadline = stored.paykit_expires_at.expect("deadline");
    let sats = stored.paykit_total_sats.expect("sats") as u64;
    let paid_units = usdt_units_for(sats);
    // The transfer is included but one unit short: review, never paid.
    let mut status_body = json!({
        "invoice_id": invoice,
        "state": "active",
        "proposal_delivery_state": "delivered",
        "request_state": "accepted",
        "payment_state": "confirmed",
        "activated_at": (deadline - Duration::minutes(30)).to_rfc3339_opts(SecondsFormat::Micros, true),
        "payment_deadline": deadline.to_rfc3339_opts(SecondsFormat::Micros, true),
        "accepted_assets": ["BTC", "USDT"],
        "payment_amounts": { "BTC": sats.to_string(), "USDT": paid_units.to_string() },
        "bitcoin": null,
        "paid_asset": null,
        "outcome": null,
        "resolved_at": null,
    });
    status_body["usdt_arbitrum"] = json!({
        "tx_hash": TX_HASH,
        "observed_amount": (paid_units - 1).to_string(),
        "confirmations": 2,
        "amount_matched": false,
        "paid_on_time": false,
        "finalized": false,
    });
    f.paykit.set_marketplace_status(invoice, status_body);
    poll_now(&f.app, at(1)).await;
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.payment_asset.as_deref(), Some("USDT"));
    assert_ne!(stored.state, "paid");
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(view["payment_amount_minor"], json!(paid_units - 1));
    assert_eq!(view["payment_quote_basis"], json!("fixed_rate"));

    let address = "0xd8da6bf26964af9d7eed9e03e53415d37aa96045";
    let (status, body) = execute(
        &f.app,
        &f.buyer.token,
        &order_command(
            "refund.confirm_destination",
            &order_id,
            stored.revision,
            json!({ "address": address }),
            31,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "address confirmed: {body}");
    let reference = format!("0x{}", "cd34".repeat(16));
    let (status, body) = resolve_call(
        &f.app,
        &f.seller.token,
        &order_id,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "refunded", "external_refund_reference": reference }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "refund recorded: {body}");
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(view["state"], json!("refunded_external"));
    assert_eq!(
        view["external_refund"]["amount_minor"],
        json!(paid_units - 1),
        "a satoshi-priced order refunds in the paid asset's units"
    );
    assert_eq!(
        view["external_refund"]["destination_address"],
        json!(address)
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn the_multi_asset_request_is_chosen_by_its_own_setting_not_by_usdt(pool: PgPool) {
    // The contract is deployed, USDT is not listed and the flag is off: the
    // request is the new body and asks for Bitcoin only.
    let f = fixture(
        pool.clone(),
        Setup {
            usdt_flag: false,
            usdt_listed: false,
            consent: false,
            ..Setup::both()
        },
    )
    .await;
    let order = checkout_usd(&f).await;
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");
    let prepare = prepare_body(&f.paykit);
    assert_eq!(prepare["amount"], json!(TOTAL_CENTS.to_string()));
    assert_eq!(prepare["asset"], json!("USD"));
    assert_eq!(prepare["accepted_assets"], json!(["BTC"]));
    assert!(prepare.get("amount_sats").is_none(), "{prepare}");
    assert_eq!(body["order"]["accepted_assets"], json!(["BTC"]));
    let (_, public) = send(
        f.app.router.clone(),
        "GET",
        &format!("/v0/sellers/{}/payment-config", f.seller.pubky),
        None,
        &Value::Null,
    )
    .await;
    assert!(
        public.get("usdt_available").is_none() && public.get("paykit_available").is_none(),
        "the flag is off, so the USDT keys are absent: {public}"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn usdt_is_never_offered_on_the_legacy_contract_even_when_listed(pool: PgPool) {
    // A deployment that lists USDT but whose paykit-server still speaks the
    // legacy contract: the request is the legacy one and USDT is not offered.
    let f = fixture(
        pool.clone(),
        Setup {
            multi_asset: false,
            ..Setup::both()
        },
    )
    .await;
    let order = checkout_usd(&f).await;
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");
    let prepare = prepare_body(&f.paykit);
    assert_eq!(prepare["amount_sats"], json!(quoted_sats()));
    assert!(prepare.get("accepted_assets").is_none(), "{prepare}");
    assert_eq!(body["order"]["accepted_assets"], json!(["BTC"]));
    let (_, public) = send(
        f.app.router.clone(),
        "GET",
        &format!("/v0/sellers/{}/payment-config", f.seller.pubky),
        None,
        &Value::Null,
    )
    .await;
    assert_eq!(public["usdt_available"], json!(false), "{public}");
    assert_eq!(public["accepted_assets"], json!(["BTC"]), "{public}");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn the_legacy_bitcoin_bind_keeps_its_service_quote_on_the_new_contract(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let order = checkout_usd(&f).await;
    let (status, body) = bind(&f, &order.order_id, "bitcoin").await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");
    let prepare = prepare_body(&f.paykit);
    assert_eq!(prepare["asset"], json!("BTC"));
    assert_eq!(prepare["amount"], json!(quoted_sats().to_string()));
    assert_eq!(prepare["accepted_assets"], json!(["BTC"]));
    let view = &body["order"];
    assert_eq!(view["payment_method"], json!("bitcoin"));
    assert!(
        view.get("accepted_assets").is_none() && view.get("payment_amounts").is_none(),
        "a legacy order keeps its projection: {view}"
    );
    assert_eq!(view["paykit_total_sats"], json!(quoted_sats()));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn on_an_rc16_upstream_the_paykit_bind_is_the_legacy_sats_request(pool: PgPool) {
    let f = fixture(
        pool.clone(),
        Setup {
            multi_asset: false,
            usdt_listed: false,
            usdt_flag: false,
            consent: false,
            ..Setup::both()
        },
    )
    .await;
    let order = checkout_usd(&f).await;
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");
    let prepare = prepare_body(&f.paykit);
    assert_eq!(prepare["amount_sats"], json!(quoted_sats()));
    for key in ["amount", "asset", "accepted_assets"] {
        assert!(prepare.get(key).is_none(), "{key} in {prepare}");
    }
    let view = &body["order"];
    assert_eq!(view["payment_method"], json!("paykit"));
    assert_eq!(view["accepted_assets"], json!(["BTC"]));
    assert_eq!(view["payment_amounts"], json!({ "BTC": quoted_sats() }));
    let stored = facts(&pool, &order.order_id).await;
    assert_eq!(stored.paykit_amount_minor, None, "legacy activation");
    drain(&f).await;
    let activate = f
        .paykit
        .calls()
        .into_iter()
        .find(|call| call.path == "/marketplace/payment-requests/activate")
        .expect("activation sent");
    assert_eq!(activate.body["total_sats"], json!(quoted_sats()));
    assert!(activate.body.get("amount").is_none(), "{}", activate.body);

    // Both requests carry quoted BTC. Only the original bind identifies
    // the refused one as Paykit after the buyer switches to bitcoin.
    let first = facts(&pool, &order.order_id).await;
    let invoice = first.paykit_invoice_id.expect("first invoice");
    let deadline = first.paykit_expires_at.expect("first deadline");
    let legacy_status = |invoice, deadline| {
        let mut status = nothing_observed(invoice, deadline);
        let fields = status.as_object_mut().expect("status object");
        fields.remove("accepted_assets");
        fields.remove("payment_amounts");
        status
    };
    let mut rejected = legacy_status(invoice, deadline);
    rejected["request_state"] = json!("rejected");
    f.paykit.set_marketplace_status(invoice, rejected.clone());
    assert_eq!(poll_now(&f.app, at(1)).await, 1);
    let second = bind_replacement(&f, order, "bitcoin").await;
    assert_ne!(second.invoice, invoice);
    f.paykit.set_marketplace_status(
        second.invoice,
        legacy_status(second.invoice, second.deadline),
    );
    rejected["payment_state"] = json!("expired");
    rejected["bitcoin"] = bitcoin_leg(3, true);
    rejected["bitcoin"]["paid_on_time"] = json!(false);
    f.paykit.set_marketplace_status(invoice, rejected);
    assert_eq!(poll_now(&f.app, at(20)).await, 1);
    let restored = facts(&pool, &second.order.order_id).await;
    assert_eq!(restored.paykit_invoice_id, Some(invoice));
    assert_eq!(restored.payment_method.as_deref(), Some("paykit"));
    assert_eq!(restored.payment_asset.as_deref(), Some("BTC"));
    let view = read_order(&f, &f.buyer.token, &second.order.order_id).await;
    assert_eq!(view["payment_quote_basis"], json!("fixed_rate"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn on_the_fork_the_paykit_bind_is_bitcoin_through_the_fork(pool: PgPool) {
    let f = fixture(
        pool.clone(),
        Setup {
            api: PaykitApi::Fork,
            multi_asset: false,
            usdt_listed: false,
            usdt_flag: false,
            consent: false,
            usd_listing: false,
            ..Setup::both()
        },
    )
    .await;
    enable_bitcoin(&f.app, &f.paykit, &f.seller).await;
    let order = create_sat_order(&f.app, &f.seller, &f.buyer).await;
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "bind failed: {body}");
    let requests = f.paykit.requests();
    assert_eq!(requests.len(), 1, "one fork prepare");
    let view = &body["order"];
    assert_eq!(view["payment_method"], json!("paykit"));
    assert_eq!(view["accepted_assets"], json!(["BTC"]));
    let stored = facts(&pool, &order.order_id).await;
    assert_eq!(stored.paykit_amount_minor, None);
    assert!(
        f.paykit
            .calls()
            .iter()
            .all(|call| !call.path.starts_with("/marketplace/")),
        "the fork has no Marketplace routes"
    );

    // The first activation failed locally, but its invoice still received money.
    let first = stored.paykit_invoice_id.expect("first invoice");
    f.paykit.set_invoice_state(first, "expired_tail");
    f.paykit.script_activate(
        first,
        vec![FakePaykitReply::Error(409, "invoice_finalized".to_string())],
    );
    drain(&f).await;
    let (status, body) = bind(&f, &order.order_id, "bitcoin").await;
    assert_eq!(status, StatusCode::OK, "switch to bitcoin: {body}");
    drain(&f).await;
    let mut late = common::paykit_review::status_confirmed("exclusive", true, 2);
    late["late_settlement"] = json!(true);
    f.paykit
        .set_status(&attempt_reference(uuid(&order.order_id), 1), late);
    assert!(poll_now(&f.app, f.app.clock.now()).await >= 1);
    let restored = facts(&pool, &order.order_id).await;
    assert_eq!(restored.paykit_invoice_id, Some(first));
    assert_eq!(restored.payment_method.as_deref(), Some("paykit"));
    assert_eq!(restored.payment_asset, None);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn the_legacy_usdt_bind_stays_refused_and_rebinding_another_method_is_refused(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let order = checkout_usd(&f).await;
    let (status, body) = bind(&f, &order.order_id, "usdt").await;
    assert_ne!(status, StatusCode::OK, "{body}");
    assert_eq!(body["error"]["reason"], json!("usdt_unavailable"), "{body}");
    assert_eq!(facts(&pool, &order.order_id).await.payment_method, None);

    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "same method is idempotent: {body}");
    let (status, body) = bind(&f, &order.order_id, "bitcoin").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(
        body["error"]["reason"],
        json!("payment_method_already_bound")
    );
    assert_eq!(
        f.paykit
            .calls()
            .iter()
            .filter(|call| call.path == "/marketplace/payment-requests/prepare")
            .count(),
        1,
        "the idempotent rebind prepared nothing"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn the_public_config_names_the_one_paykit_method_and_its_assets(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let (status, body) = send(
        f.app.router.clone(),
        "GET",
        &format!("/v0/sellers/{}/payment-config", f.seller.pubky),
        None,
        &Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["paykit_available"], json!(true), "{body}");
    assert_eq!(body["accepted_assets"], json!(["BTC", "USDT"]), "{body}");
    assert_eq!(body["bitcoin_available"], json!(true));
    assert_eq!(body["usdt_available"], json!(true));

    put_config(
        &f.app,
        &f.seller.token,
        json!({ "bitcoin_enabled": true, "usdt_enabled": false }),
    )
    .await;
    let (_, body) = send(
        f.app.router.clone(),
        "GET",
        &format!("/v0/sellers/{}/payment-config", f.seller.pubky),
        None,
        &Value::Null,
    )
    .await;
    assert_eq!(body["paykit_available"], json!(true), "{body}");
    assert_eq!(body["accepted_assets"], json!(["BTC"]), "{body}");
    assert_eq!(body["usdt_available"], json!(false));

    put_config(
        &f.app,
        &f.seller.token,
        json!({ "bitcoin_enabled": false, "usdt_enabled": true }),
    )
    .await;
    let (_, body) = send(
        f.app.router.clone(),
        "GET",
        &format!("/v0/sellers/{}/payment-config", f.seller.pubky),
        None,
        &Value::Null,
    )
    .await;
    assert_eq!(
        body["paykit_available"],
        json!(true),
        "a seller who takes only USDT is offered Paykit: {body}"
    );
    assert_eq!(body["accepted_assets"], json!(["USDT"]), "{body}");
    assert_eq!(body["bitcoin_available"], json!(false));
}

// ---------------------------------------------------------------------------
// Settlement by the rail that paid
// ---------------------------------------------------------------------------

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn usdt_pays_at_inclusion_and_fulfilment_waits_for_finality(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();

    let mut leg = usdt_leg(1, true, true, false);
    leg["payment_address"] = json!(PAYMENT_ADDRESS);
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(active.invoice, active.deadline, leg),
    );
    assert_eq!(poll_now(&f.app, at(1)).await, 1);

    let (payment_state, amount, currency, exponent, _) = payment_row(&pool, &order_id).await;
    assert_eq!(payment_state, "confirmed");
    assert_eq!(
        (amount, currency.as_str(), exponent),
        (TOTAL_USDT_UNITS as i64, "USDT", 6),
        "the payment is retyped to the rail that paid"
    );
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(view["state"], json!("paid"));
    assert_eq!(view["payment_method"], json!("paykit"));
    assert_eq!(view["payment_asset"], json!("USDT"));
    assert_eq!(view["payment_network"], json!("arbitrum-one"));
    assert_eq!(view["payment_amount_minor"], json!(TOTAL_USDT_UNITS));
    assert_eq!(view["payment_exponent"], json!(6));
    assert_eq!(view["payment_quote_basis"], json!("parity"));
    assert_eq!(view["payment_finality"], json!("pending"));
    assert_eq!(view["payment_address"], json!(PAYMENT_ADDRESS));
    assert_eq!(view["accepted_assets"], json!(["BTC", "USDT"]));
    let receipt: (String, i64, i32) =
        sqlx::query_as("SELECT currency, total_minor, exponent FROM receipts WHERE order_id = $1")
            .bind(uuid(&order_id))
            .fetch_one(&pool)
            .await
            .expect("receipt");
    assert_eq!(
        (receipt.0.as_str(), receipt.1, receipt.2),
        ("USDT", TOTAL_USDT_UNITS as i64, 6)
    );

    let revision = facts(&pool, &order_id).await.revision;
    let (status, body) = execute(&f.app, &f.seller.token, &ship(&order_id, revision, 1)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
    assert_eq!(
        body["error"]["reason"],
        json!("payment_not_final"),
        "{body}"
    );
    assert_eq!(facts(&pool, &order_id).await.state, "paid");

    let mut leg = usdt_leg(220, true, true, true);
    leg["payment_address"] = json!(format!("0x{}", "1".repeat(40)));
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(active.invoice, active.deadline, leg),
    );
    assert_eq!(poll_now(&f.app, at(2)).await, 1, "finality moves the order");
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(
        view["payment_address"],
        json!(PAYMENT_ADDRESS),
        "a later report never replaces the address"
    );
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.payment_finality.as_deref(), Some("final"));
    let (status, body) = execute(
        &f.app,
        &f.seller.token,
        &ship(&order_id, stored.revision, 2),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "ship after finality: {body}");
    assert_eq!(body["result"]["order"]["payment_finality"], json!("final"));
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM events WHERE aggregate_id = 'order:' || $1::text \
             AND kind = 'payment.finality_changed'",
            &order_id
        )
        .await,
        2,
        "pending, then final"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_usdt_payment_settles_without_a_usable_payment_address(pool: PgPool) {
    for unusable in [
        json!("0x1234"),
        // The checksummed address below with one letter in the wrong case.
        json!("0xD8dA6BF26964aF9D7eEd9e03E53415D37aA96045"),
        json!(ZERO_ADDRESS),
        json!(null),
        json!(42),
        json!({ "address": PAYMENT_ADDRESS }),
    ] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let active = active_order(&f).await;
        let mut leg = usdt_leg(1, true, true, false);
        leg["payment_address"] = unusable.clone();
        f.paykit.set_marketplace_status(
            active.invoice,
            usdt_status(active.invoice, active.deadline, leg),
        );
        assert_eq!(poll_now(&f.app, at(1)).await, 1, "{unusable}");

        let view = read_order(&f, &f.buyer.token, &active.order.order_id).await;
        assert_eq!(view["state"], json!("paid"), "{unusable}");
        assert_eq!(view["payment_asset"], json!("USDT"));
        assert!(view.get("payment_address").is_none(), "{view}");
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_checksummed_payment_address_is_kept_in_lower_case_on_every_route(pool: PgPool) {
    // Paid, waiting for the seller, short money and late money.
    for (seller_confirms, matched, on_time) in [
        (false, true, true),
        (true, true, true),
        (false, false, true),
        (false, true, false),
    ] {
        let case = format!("seller {seller_confirms}, matched {matched}, on time {on_time}");
        let f = if seller_confirms {
            seller_fixture(pool.clone()).await
        } else {
            fixture(pool.clone(), Setup::both()).await
        };
        let active = active_order(&f).await;
        let mut leg = usdt_leg(1, matched, on_time, false);
        leg["tx_hash"] = json!(transfer_for(&active));
        leg["payment_address"] = json!("0xd8dA6BF26964aF9D7eEd9e03E53415D37aA96045");
        f.paykit.set_marketplace_status(
            active.invoice,
            status_body(
                active.invoice,
                active.deadline,
                StatusSpec {
                    payment_state: "confirmed",
                    bitcoin: None,
                    usdt: Some(leg),
                    paid_asset: (matched && on_time).then_some("USDT"),
                },
            ),
        );
        poll_now(&f.app, at(1)).await;
        let view = read_order(&f, &f.buyer.token, &active.order.order_id).await;
        assert_eq!(view["payment_address"], json!(PAYMENT_ADDRESS), "{case}");
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn migration_0118_reruns_and_refuses_an_unusable_address(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let order = checkout_usd(&f).await;
    let mut tx = pool.begin().await.expect("tx");
    sqlx::raw_sql(include_str!("../migrations/0118_usdt_payment_address.sql"))
        .execute(&mut *tx)
        .await
        .expect("0118 must be directly rerunnable");
    tx.commit().await.expect("commit");
    let store = async |address: &str| {
        sqlx::query("UPDATE orders SET payment_address = $2 WHERE id = $1")
            .bind(uuid(&order.order_id))
            .bind(address)
            .execute(&pool)
            .await
    };
    store(PAYMENT_ADDRESS).await.expect("a usable address");
    for address in [
        ZERO_ADDRESS,
        "0xd8dA6BF26964aF9D7eEd9e03E53415D37aA96045",
        "0x1234",
    ] {
        let error = store(address).await.expect_err(address).to_string();
        assert!(error.contains("orders_payment_address_check"), "{error}");
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_reorged_usdt_transfer_reverts_until_it_returns_and_final_is_terminal(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("pending")
    );

    f.paykit.set_marketplace_status(
        active.invoice,
        nothing_observed(active.invoice, active.deadline),
    );
    poll_now(&f.app, at(2)).await;
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.payment_finality.as_deref(), Some("reverted"));
    assert_eq!(stored.state, "paid", "finality never un-pays the order");
    let (status, body) = execute(
        &f.app,
        &f.seller.token,
        &ship(&order_id, stored.revision, 3),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("payment_not_final"));

    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&f.app, at(3)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("pending"),
        "a transfer that reappears is pending again"
    );

    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(300, true, true, true),
        ),
    );
    poll_now(&f.app, at(4)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("final")
    );
    f.paykit.set_marketplace_status(
        active.invoice,
        nothing_observed(active.invoice, active.deadline),
    );
    poll_now(&f.app, at(5)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("final"),
        "a finalized transfer is never reverted by a later poll"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_unavailable_status_never_reverts_a_usdt_payment(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    f.paykit.fail_marketplace_status_with(503, "unavailable");
    poll_now(&f.app, at(2)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("pending")
    );
    f.paykit.clear_marketplace_status_failure();
    // `paid_asset` names Bitcoin, which has no observation: the echo
    // disagrees with itself and the whole status fails closed.
    let mut malformed = usdt_status(
        active.invoice,
        active.deadline,
        usdt_leg(1, true, true, false),
    );
    malformed["paid_asset"] = json!("BTC");
    f.paykit.set_marketplace_status(active.invoice, malformed);
    poll_now(&f.app, at(3)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("pending"),
        "a status that fails closed is never read as a reorg"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn bitcoin_through_the_paykit_method_settles_as_before_and_records_its_rail(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: None,
                paid_asset: Some("BTC"),
            },
        ),
    );
    assert_eq!(poll_now(&f.app, at(1)).await, 1);
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(view["state"], json!("paid"));
    assert_eq!(view["payment_asset"], json!("BTC"));
    assert_eq!(view["payment_network"], json!("bitcoin"));
    assert_eq!(view["payment_amount_minor"], json!(quoted_sats()));
    assert_eq!(view["payment_exponent"], json!(8));
    assert_eq!(view["payment_quote_basis"], json!("fixed_rate"));
    assert!(view.get("payment_finality").is_none(), "{view}");
    let payment = payment_row(&pool, &order_id).await;
    assert_eq!(
        (payment.1, payment.2.as_str(), payment.3),
        (quoted_sats() as i64, "SAT", 0)
    );
    let stored = facts(&pool, &order_id).await;
    let (status, body) = execute(
        &f.app,
        &f.seller.token,
        &ship(&order_id, stored.revision, 4),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "Bitcoin ships at once: {body}");
}

/// Only a Bitcoin payment of the quoted amount waits for a block with a longer
/// hold: a USDT transfer is in one within seconds, and another amount than the
/// quote goes to review.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn only_a_seen_bitcoin_payment_of_the_quoted_amount_extends_the_hold(pool: PgPool) {
    let mut other_amount = bitcoin_leg(0, true);
    other_amount["observed_sats"] = json!(quoted_sats() + 1);
    let usdt = usdt_leg(0, true, true, false);
    for (bitcoin, usdt, extends) in [
        (None, Some(usdt.clone()), false),
        (Some(other_amount), None, false),
        (Some(bitcoin_leg(0, true)), None, true),
        (Some(bitcoin_leg(0, true)), Some(usdt), true),
    ] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let active = active_order(&f).await;
        let report = status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "detected",
                bitcoin,
                usdt,
                paid_asset: None,
            },
        );
        f.paykit
            .set_marketplace_status(active.invoice, report.clone());
        for poll in [1, 2] {
            poll_now(&f.app, at(poll)).await;
            let (request_state, hold, bind_hold): (String, DateTime<Utc>, DateTime<Utc>) =
                sqlx::query_as(
                    "SELECT paykit_request_state, hold_expires_at, paykit_prepare_expires_at \
                     + make_interval(secs => paykit_payment_window_seconds + 60) \
                     FROM orders WHERE id = $1",
                )
                .bind(uuid(&active.order.order_id))
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(request_state, "detected", "{report}");
            let expected = if extends {
                active.deadline + Duration::hours(24)
            } else {
                bind_hold
            };
            assert_eq!(hold, expected, "poll {poll} of {report}");
        }
    }
}

/// With a USDT transfer on its way too, the seen Bitcoin payment still marks the
/// order and moves its hold in one step: when one of the two fails, the next
/// poll does both.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_bitcoin_payment_seen_beside_usdt_marks_and_holds_together(pool: PgPool) {
    let state_and_hold = |active: &Active| {
        sqlx::query_as::<_, (String, DateTime<Utc>)>(
            "SELECT paykit_request_state, hold_expires_at FROM orders WHERE id = $1",
        )
        .bind(uuid(&active.order.order_id))
        .fetch_one(&pool)
    };
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let before = state_and_hold(&active).await.unwrap();
    let report = status_body(
        active.invoice,
        active.deadline,
        StatusSpec {
            payment_state: "detected",
            bitcoin: Some(bitcoin_leg(0, true)),
            usdt: Some(usdt_leg(0, true, true, false)),
            paid_asset: None,
        },
    );
    f.paykit.set_marketplace_status(active.invoice, report);
    fail_detected_hold_changes(&pool).await;
    poll_now(&f.app, at(1)).await;
    assert_eq!(state_and_hold(&active).await.unwrap(), before);

    restore_detected_hold_changes(&pool).await;
    poll_now(&f.app, at(2)).await;
    assert_eq!(
        state_and_hold(&active).await.unwrap(),
        ("detected".into(), active.deadline + Duration::hours(24))
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_usdt_transfer_for_the_wrong_amount_or_too_late_goes_to_review_never_paid(pool: PgPool) {
    for (matched, on_time) in [(false, true), (true, false)] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let active = active_order(&f).await;
        let order_id = active.order.order_id.clone();
        f.paykit.set_marketplace_status(
            active.invoice,
            status_body(
                active.invoice,
                active.deadline,
                StatusSpec {
                    payment_state: "confirmed",
                    bitcoin: None,
                    usdt: Some(usdt_leg(1, matched, on_time, false)),
                    paid_asset: None,
                },
            ),
        );
        poll_now(&f.app, at(1)).await;
        let stored = facts(&pool, &order_id).await;
        assert_ne!(stored.state, "paid", "matched {matched}, on time {on_time}");
        assert_eq!(stored.payment_asset.as_deref(), Some("USDT"));
        let payment = payment_row(&pool, &order_id).await;
        assert_ne!(
            payment.0, "confirmed",
            "matched {matched}, on time {on_time}"
        );
    }
}

/// A transfer of the full amount that paykit-server did not credit, with the
/// reason it gives.
fn not_credited_leg(not_credited: &str, on_time: bool) -> Value {
    let mut leg = usdt_leg(1, true, on_time, false);
    leg["amount_matched"] = json!(false);
    leg["not_credited"] = json!(not_credited);
    leg
}

/// Polls an order that got such a transfer, before or after its payment
/// window ran out here, and returns the reason its seller reads.
async fn reviewed_reason(pool: &PgPool, not_credited: &str, on_time: bool, over: bool) -> String {
    let case = format!("{not_credited}, over {over}");
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    let mut now = at(1);
    if over {
        now = hold_expires_at(pool, &order_id).await.expect("a hold");
        expire_due_payment_windows(&f.app.state, now)
            .await
            .expect("expiry runs");
        assert_eq!(facts(pool, &order_id).await.state, "cancelled", "{case}");
    }
    f.paykit.set_marketplace_status(
        active.invoice,
        mismatched_usdt_status(&active, not_credited_leg(not_credited, on_time)),
    );
    assert_eq!(poll_now(&f.app, now).await, 1, "{case}");
    assert_eq!(poll_now(&f.app, now).await, 0, "decided once: {case}");

    // The unit is free again when the window ran out, and still nothing pays.
    let stored = facts(pool, &order_id).await;
    let expected = if over { "cancelled" } else { "pending_payment" };
    assert_eq!(stored.state, expected, "{case}");
    assert_eq!(stored.payment_asset.as_deref(), Some("USDT"), "{case}");
    let (state, reason) = payment_and_reason(pool, &order_id).await;
    assert_eq!(state, "manual_review", "{case}");
    let reason = reason.expect("a review reason");
    let notices = delivered_notifications(&f.app, &f.seller.token, "bitcoin_manual_review").await;
    assert_eq!(notices.len(), 1, "the seller is told once: {case}");
    assert_eq!(notices[0]["review_reason"], json!(reason), "{case}");
    reason
}

/// Nothing paid the order: it shows no transfer and nobody has to decide.
async fn assert_unpaid(f: &Fixture, active: &Active, payment: &str, case: &str) {
    let order_id = &active.order.order_id;
    assert_eq!(
        payment_and_reason(&f.app.pool, order_id).await,
        (payment.into(), None),
        "{case}"
    );
    let view = read_order(f, &f.seller.token, order_id).await;
    for field in [
        "payment_asset",
        "payment_amount_minor",
        "payment_address",
        "payment_finality",
        "paykit_observation",
    ] {
        assert!(view[field].is_null(), "{case}, {field}: {view}");
    }
}

/// Ends the order's hold: an order nobody paid expires with its payment.
async fn assert_expires_unpaid(f: &Fixture, active: &Active, case: &str) {
    let order_id = &active.order.order_id;
    let end = hold_expires_at(&f.app.pool, order_id)
        .await
        .expect("a hold");
    expire_due_payment_windows(&f.app.state, end)
        .await
        .expect("expiry runs");
    assert_eq!(facts(&f.app.pool, order_id).await.state, "cancelled");
    assert_unpaid(f, active, "expired", case).await;
}

async fn review_notices(f: &Fixture) -> usize {
    delivered_notifications(&f.app, &f.seller.token, "bitcoin_manual_review")
        .await
        .len()
}

/// A status with Bitcoin that pays the order, and this USDT leg beside it.
fn bitcoin_beside(active: &Active, usdt: Option<Value>, paid_asset: &'static str) -> Value {
    status_body(
        active.invoice,
        active.deadline,
        StatusSpec {
            payment_state: "confirmed",
            bitcoin: Some(bitcoin_leg(3, true)),
            usdt,
            paid_asset: Some(paid_asset),
        },
    )
}

/// Paid with Bitcoin alone: nothing is left for a seller or an operator.
async fn assert_paid_with_bitcoin(f: &Fixture, active: &Active, case: &str) {
    let stored = facts(&f.app.pool, &active.order.order_id).await;
    assert_eq!(stored.state, "paid", "{case}");
    assert_eq!(stored.payment_asset.as_deref(), Some("BTC"), "{case}");
    assert_eq!(stored.paykit_second_rail_at, None, "{case}");
}

async fn held_attempts(pool: &PgPool, order_id: &str) -> Vec<(String, Option<String>)> {
    sqlx::query_as(
        "SELECT state, review_reason FROM paykit_superseded_attempts WHERE order_id = $1",
    )
    .bind(uuid(order_id))
    .fetch_all(pool)
    .await
    .expect("held attempts")
}

/// An entry of the order's own request among the released ones, in this state.
async fn record_released_request(pool: &PgPool, order_id: &str, state: &str) {
    sqlx::query(
        "INSERT INTO paykit_superseded_attempts \
         (order_id, invoice_id, reference, paykit_api, payment_reference, operation_id, \
          payment_window_seconds, asset, total_sats, released_at, state, closed_at, \
          review_reason, observation, resolution_outcome, resolution_note, resolved_by, \
          resolved_at) \
         SELECT id, paykit_invoice_id, paykit_request_reference, paykit_api, \
          paykit_payment_reference, paykit_operation_id, paykit_payment_window_seconds, \
          paykit_asset, paykit_total_sats, $2, $3, CASE WHEN $3 <> 'watching' THEN $2 END, \
          CASE WHEN $3 = 'resolved' THEN 'detected_unconfirmed' END, \
          CASE WHEN $3 = 'resolved' THEN jsonb_build_object('txid', $4) END, \
          CASE WHEN $3 = 'resolved' THEN 'dismissed' END, \
          CASE WHEN $3 = 'resolved' THEN 'dropped' END, \
          CASE WHEN $3 = 'resolved' THEN 'operator' END, \
          CASE WHEN $3 = 'resolved' THEN $2 END \
         FROM orders WHERE id = $1",
    )
    .bind(uuid(order_id))
    .bind(at(0))
    .bind(state)
    .bind(BTC_TXID)
    .execute(pool)
    .await
    .expect("released request");
}

/// The transactions of the payments an operator has of the order, the newest
/// one first.
async fn with_operator(pool: &PgPool, order_id: &str) -> Vec<String> {
    let entry: Option<Value> = sqlx::query_scalar(
        "SELECT observation FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND state = 'needs_review' AND review_reason = 'payment_settled'",
    )
    .bind(uuid(order_id))
    .fetch_optional(pool)
    .await
    .expect("operator's entry");
    let mut payments = vec![];
    let mut entry = entry.as_ref();
    while let Some(details) = entry {
        let seen = details.get("observation").unwrap_or(details);
        payments.push(seen["txid"].as_str().expect("a transaction").to_owned());
        entry = details.pointer("/held_before/observation");
    }
    payments
}

/// A seller can confirm Bitcoin more than a day after the deadline. An operator
/// still gets the USDT that Paykit saw beside it while the seller decided: seen
/// before its block, first seen in a block, or missing from a later report.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn usdt_seen_while_the_seller_decides_about_bitcoin_reaches_an_operator(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    let mut missed = vec![];
    for case in [[Some(0), Some(1)], [None, Some(1)], [Some(1), None]] {
        let active = active_order(&f).await;
        let order_id = &active.order.order_id;
        let report = |usdt_confirmations: Option<u32>| {
            let usdt = usdt_confirmations.map(|count| {
                let mut transfer = usdt_leg(count, true, true, false);
                transfer["tx_hash"] = json!(transfer_for(&active));
                transfer
            });
            bitcoin_beside(&active, usdt, "BTC")
        };
        let entered = active.deadline + Duration::minutes(1);
        let polls = [None, case[0], case[1]].into_iter().zip([0, 8, 16]);
        for (usdt, hours) in polls {
            f.paykit
                .set_marketplace_status(active.invoice, report(usdt));
            poll_now(&f.app, entered + Duration::hours(hours)).await;
        }
        assert_eq!(held_attempts(&pool, order_id).await, [], "{case:?}");
        let (status, body) = confirm(&f, &f.seller.token, order_id).await;
        assert_eq!(status, StatusCode::OK, "{case:?}: {body}");
        assert_paid_with_bitcoin(&f, &active, &format!("{case:?}")).await;

        f.paykit
            .set_marketplace_status(active.invoice, report(Some(2)));
        poll_now(&f.app, entered + Duration::hours(24)).await;
        if with_operator(&pool, order_id).await != [transfer_for(&active)] {
            missed.push(case);
        }
    }
    assert_eq!(missed, [[None; 2]; 0], "USDT that no operator gets");
}

/// An order that has waited for its seller on Bitcoin since just after its
/// deadline. Paykit now sees USDT beside it. Returns when it began to wait.
async fn usdt_beside_bitcoin_that_waits(f: &Fixture) -> (Active, DateTime<Utc>) {
    let active = active_order(f).await;
    let since = active.deadline + Duration::minutes(1);
    let alone = bitcoin_beside(&active, None, "BTC");
    f.paykit.set_marketplace_status(active.invoice, alone);
    poll_now(&f.app, since).await;
    let mut transfer = usdt_leg(1, true, true, false);
    transfer["tx_hash"] = json!(transfer_for(&active));
    let both = bitcoin_beside(&active, Some(transfer), "BTC");
    f.paykit.set_marketplace_status(active.invoice, both);
    (active, since)
}

/// The report that shows the USDT is still on its way when the seller confirms
/// the Bitcoin, and polls for a second payment end soon after. An operator gets
/// the USDT all the same.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn usdt_seen_just_as_the_seller_confirms_bitcoin_reaches_an_operator(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    let (active, since) = usdt_beside_bitcoin_that_waits(&f).await;
    let order_id = &active.order.order_id;
    poll_slowly(&f, active.invoice, since + Duration::hours(16), async {
        let (status, body) = confirm(&f, &f.seller.token, order_id).await;
        assert_eq!(status, StatusCode::OK, "{body}");
    })
    .await;
    assert_paid_with_bitcoin(&f, &active, "confirmed").await;

    poll_now(&f.app, since + Duration::hours(24)).await;
    assert_eq!(
        with_operator(&pool, order_id).await,
        [transfer_for(&active)]
    );
}

/// The seller doesn't answer for the Bitcoin until `over`, and then closes its
/// review without a refund.
async fn give_bitcoin_up(f: &Fixture, order_id: &str, over: DateTime<Utc>) {
    let routed = marketplace_service::bitcoin_review::route_due_seller_confirmation_windows(
        &f.app.state,
        over,
    )
    .await
    .expect("window reaper runs");
    assert_eq!(routed, 1);
    resolve_review(f, order_id, "abandoned").await;
    assert_eq!(facts(&f.app.pool, order_id).await.state, "cancelled");
}

/// The report that shows the USDT is still on its way when the seller gives the
/// Bitcoin up, which cancels the order. An operator gets the USDT all the same.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn usdt_seen_just_as_the_seller_gives_bitcoin_up_reaches_an_operator(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    let (active, since) = usdt_beside_bitcoin_that_waits(&f).await;
    let order_id = &active.order.order_id;
    let over = since + Duration::hours(25);
    poll_slowly(&f, active.invoice, since + Duration::hours(16), async {
        give_bitcoin_up(&f, order_id, over).await;
    })
    .await;

    poll_now(&f.app, over + Duration::hours(1)).await;
    assert_eq!(
        with_operator(&pool, order_id).await,
        [transfer_for(&active)]
    );
    assert_eq!(facts(&pool, order_id).await.state, "cancelled");
}

/// The seller has given the Bitcoin up after its USDT was reported. An operator
/// gets that USDT.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn usdt_beside_bitcoin_that_the_seller_gave_up_reaches_an_operator(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    let (active, since) = usdt_beside_bitcoin_that_waits(&f).await;
    let order_id = &active.order.order_id;
    poll_now(&f.app, since + Duration::hours(16)).await;
    let over = since + Duration::hours(25);
    give_bitcoin_up(&f, order_id, over).await;

    for hours in [1, 2] {
        poll_now(&f.app, over + Duration::hours(hours)).await;
        assert_eq!(
            with_operator(&pool, order_id).await,
            [transfer_for(&active)]
        );
        assert_eq!(facts(&pool, order_id).await.state, "cancelled");
    }
}

/// A transfer that Paykit says has paid for something else.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_usdt_transfer_used_elsewhere_pays_nothing(pool: PgPool) {
    for over in [false, true] {
        let case = format!("over {over}");
        let f = fixture(pool.clone(), Setup::both()).await;
        let active = active_order(&f).await;
        if over {
            assert_expires_unpaid(&f, &active, &case).await;
        }
        let leg = not_credited_leg("used_elsewhere", !over);
        f.paykit
            .set_marketplace_status(active.invoice, mismatched_usdt_status(&active, leg.clone()));
        assert_eq!(poll_now(&f.app, at(1)).await, 0, "{case}");
        if !over {
            assert_unpaid(&f, &active, "awaiting_entitlement", &case).await;
            assert_expires_unpaid(&f, &active, &case).await;
        }
        assert_unpaid(&f, &active, "expired", &case).await;
        assert_eq!(review_notices(&f).await, 0, "{case}");

        let paid = active_order(&f).await;
        f.paykit
            .set_marketplace_status(paid.invoice, bitcoin_beside(&paid, Some(leg), "BTC"));
        for poll in [2, 3] {
            poll_now(&f.app, at(poll)).await;
            assert_paid_with_bitcoin(&f, &paid, &case).await;
        }
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_late_usdt_transfer_paykit_did_not_credit_waits_for_the_seller(pool: PgPool) {
    for over in [false, true] {
        let reason = reviewed_reason(&pool, "late", false, over).await;
        assert_eq!(reason, "late_settlement", "over {over}");
    }
}

/// An auction winner's item is held by the reservation. A transfer Paykit did
/// not credit waits for the seller under its own reason there too, and the
/// winner keeps the item meanwhile.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_auction_winners_uncredited_usdt_is_reviewed_while_the_item_is_held(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let Active {
        order: PendingOrder { order_id, .. },
        invoice,
        deadline,
    } = active_auction_order(&f, 1).await;

    f.paykit.set_marketplace_status(
        invoice,
        status_body(
            invoice,
            deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(not_credited_leg("late", false)),
                paid_asset: None,
            },
        ),
    );
    let poll = deadline - Duration::minutes(1);
    assert_eq!(poll_now(&f.app, poll).await, 1);
    expire_due_reservations(&pool, poll).await.expect("sweep");
    expire_due_payment_windows(&f.app.state, poll)
        .await
        .expect("expiry runs");
    assert_eq!(
        payment_and_reason(&pool, &order_id).await,
        ("manual_review".into(), Some("late_settlement".into()))
    );
    let held: (String, String) = sqlx::query_as(
        "SELECT o.state, r.status FROM orders o \
             JOIN reservations r ON r.listing_aggregate_id = o.auction_aggregate_id \
             WHERE o.id = $1",
    )
    .bind(uuid(&order_id))
    .fetch_one(&pool)
    .await
    .expect("the winner's reservation");
    let expected = ("pending_payment".into(), "active".into());
    assert_eq!(held, expected);
}

/// A review that ends without a payment gives an auction winner's reservation
/// its own end again, also while a transfer is in no block. A transfer in a
/// block keeps it.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_auction_review_without_a_payment_gives_the_reservation_its_own_end(pool: PgPool) {
    for included in [false, true] {
        let case = format!("transfer in a block: {included}");
        let f = fixture(pool.clone(), Setup::both()).await;
        let other = active_order(&f).await;
        let auction = active_auction_order(&f, 1 + u64::from(included)).await;
        let order_id = auction.order.order_id.clone();
        let reservation = || async {
            sqlx::query_as::<_, (String, DateTime<Utc>)>(
                "SELECT r.status, r.expires_at FROM orders o JOIN reservations r \
                 ON r.listing_aggregate_id = o.auction_aggregate_id \
                 AND r.buyer_pubky = o.buyer_pubky WHERE o.id = $1",
            )
            .bind(uuid(&order_id))
            .fetch_one(&pool)
            .await
            .expect("the winner's reservation")
        };
        let (_, own_end) = reservation().await;
        report_late_transfer(&f, &auction, Some(PAYMENT_ADDRESS));
        poll_now(&f.app, at(1)).await;
        assert_eq!(
            payment_and_reason(&pool, &order_id).await.0,
            "manual_review",
            "{case}"
        );
        // As if a payment seen earlier had moved it past its own end.
        sqlx::query(
            "UPDATE reservations r SET expires_at = $2 FROM orders o \
             WHERE o.id = $1 AND r.listing_aggregate_id = o.auction_aggregate_id \
             AND r.buyer_pubky = o.buyer_pubky",
        )
        .bind(uuid(&order_id))
        .bind(own_end + Duration::days(1))
        .execute(&pool)
        .await
        .expect("moved");
        not_polled_before(&f, &auction, 5).await;
        report_paid_by_the_transfer_for(&f, &auction, &other);
        poll_now(&f.app, at(4)).await;
        assert_eq!(facts(&pool, &other.order.order_id).await.state, "paid");

        let second = second_transfer_for(&auction);
        let status = if included {
            let mut leg = not_credited_leg("late", false);
            leg["tx_hash"] = json!(second);
            mismatched_usdt_status(&auction, leg)
        } else {
            let mut leg = usdt_leg(0, true, true, false);
            leg["tx_hash"] = json!(second);
            let mut status = mismatched_usdt_status(&auction, leg);
            status["payment_state"] = json!("detected");
            status
        };
        f.paykit.set_marketplace_status(auction.invoice, status);
        sqlx::query("UPDATE orders SET paykit_last_checked_at = NULL WHERE id = $1")
            .bind(uuid(&order_id))
            .execute(&pool)
            .await
            .expect("due");
        let end = own_end + Duration::seconds(60);
        poll_now(&f.app, end).await;
        expire_due_reservations(&pool, end).await.expect("sweep");
        expire_due_payment_windows(&f.app.state, end)
            .await
            .expect("expiry runs");

        let (status, expires_at) = reservation().await;
        let state = facts(&pool, &order_id).await.state;
        if included {
            assert_eq!(status, "active", "{case}");
            assert!(expires_at > own_end, "{case}: {expires_at}");
            assert_eq!(state, "pending_payment", "{case}");
        } else {
            assert_eq!(expires_at, own_end, "{case}");
            assert_eq!(status, "expired", "{case}");
            assert_eq!(state, "cancelled", "{case}");
        }
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn usdt_for_a_request_that_ended_waits_for_the_seller(pool: PgPool) {
    for over in [false, true] {
        let reason = reviewed_reason(&pool, "request_ended", true, over).await;
        assert_eq!(reason, "late_settlement", "over {over}");
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn usdt_for_a_seller_without_an_app_waits_for_the_seller(pool: PgPool) {
    for over in [false, true] {
        let reason = reviewed_reason(&pool, "seller_disconnected", true, over).await;
        assert_eq!(reason, "late_settlement", "over {over}");
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_unknown_not_credited_reason_is_reviewed_like_the_wrong_amount(pool: PgPool) {
    for over in [false, true] {
        let reason = reviewed_reason(&pool, "something_new", true, over).await;
        assert_eq!(reason, "amount_mismatch", "over {over}");
    }
}

/// The amount decides when only this service finds it wrong: the seller reads
/// about the amount, whatever else paykit-server says about the transfer.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_late_transfer_of_another_amount_than_offered_is_reviewed_for_it(pool: PgPool) {
    for over in [false, true] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let active = active_order(&f).await;
        let order_id = &active.order.order_id;
        let mut now = at(1);
        if over {
            now = hold_expires_at(&pool, order_id).await.expect("a hold");
            expire_due_payment_windows(&f.app.state, now)
                .await
                .expect("expiry runs");
        }
        let mut leg = usdt_leg(1, false, false, false);
        leg["amount_matched"] = json!(true);
        leg["not_credited"] = json!("late");
        f.paykit
            .set_marketplace_status(active.invoice, mismatched_usdt_status(&active, leg));
        assert_eq!(poll_now(&f.app, now).await, 1, "over {over}");
        assert_eq!(
            payment_and_reason(&pool, order_id).await,
            ("manual_review".into(), Some("amount_mismatch".into())),
            "over {over}"
        );
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn not_credited_never_decides_whether_usdt_pays(pool: PgPool) {
    for not_credited in [Value::Null, json!("late")] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let active = active_order(&f).await;
        let mut leg = usdt_leg(1, true, true, false);
        leg["not_credited"] = not_credited.clone();
        f.paykit.set_marketplace_status(
            active.invoice,
            usdt_status(active.invoice, active.deadline, leg),
        );
        assert_eq!(poll_now(&f.app, at(1)).await, 1);
        let stored = facts(&pool, &active.order.order_id).await;
        assert_eq!(stored.state, "paid", "{not_credited}");
    }
}

/// The transaction of a transfer the buyer sent for this order.
fn transfer_for(active: &Active) -> String {
    format!("0x{0}{0}", active.invoice.simple())
}

/// The transaction of a second transfer the buyer sent for this order.
fn second_transfer_for(active: &Active) -> String {
    format!("0x{0}{0}", uuid(&active.order.order_id).simple())
}

/// Reports the order's transfer as too late, with the address paykit-server
/// names for a refund, if any.
fn report_late_transfer(f: &Fixture, active: &Active, address: Option<&str>) {
    let mut leg = not_credited_leg("late", false);
    leg["tx_hash"] = json!(transfer_for(active));
    leg["payment_address"] = json!(address);
    f.paykit
        .set_marketplace_status(active.invoice, mismatched_usdt_status(active, leg));
}

/// Reports the transfer sent for `first` as the payment of `second`, on time.
fn report_paid_by_the_transfer_for(f: &Fixture, first: &Active, second: &Active) {
    report_paid_by(f, transfer_for(first), second);
}

/// Reports a transfer as the payment of `order`, on time.
fn report_paid_by(f: &Fixture, transfer: String, order: &Active) {
    let mut leg = usdt_leg(1, true, true, false);
    leg["tx_hash"] = json!(transfer);
    leg["payment_address"] = json!(PAYMENT_ADDRESS);
    f.paykit.set_marketplace_status(
        order.invoice,
        usdt_status(order.invoice, order.deadline, leg),
    );
}

/// An order whose late transfer waits for its seller, with the buyer's refund
/// address confirmed.
async fn late_transfer_in_review(f: &Fixture) -> Active {
    let active = active_order(f).await;
    report_late_transfer(f, &active, Some(PAYMENT_ADDRESS));
    assert_eq!(poll_now(&f.app, at(1)).await, 1);
    let order_id = &active.order.order_id;
    let review = ("manual_review".into(), Some("late_settlement".into()));
    assert_eq!(payment_and_reason(&f.app.pool, order_id).await, review);
    assert_eq!(
        read_order(f, &f.buyer.token, order_id).await["payment_address"],
        json!(PAYMENT_ADDRESS)
    );
    let (status, body) = confirm_refund_address(f, order_id, 41).await;
    assert_eq!(status, StatusCode::OK, "address: {body}");
    active
}

/// The same for an order the buyer had cancelled, without a refund address.
async fn late_transfer_of_a_cancelled_order(f: &Fixture) -> Active {
    let active = active_order(f).await;
    cancel_order(f, &active).await;
    report_late_transfer(f, &active, Some(PAYMENT_ADDRESS));
    assert_eq!(poll_now(&f.app, at(1)).await, 1);
    active
}

/// Reports on `order`, which it doesn't pay, the transfer the buyer sent for
/// `sent_for`.
fn report_transfer(f: &Fixture, sent_for: &Active, order: &Active, mut leg: Value) {
    leg["tx_hash"] = json!(transfer_for(sent_for));
    f.paykit
        .set_marketplace_status(order.invoice, mismatched_usdt_status(order, leg));
}

/// An order in review because of this leg, with the buyer's refund address
/// confirmed. The transfer is its own, or the one sent for `sent_for`.
async fn reviewed_order(f: &Fixture, sent_for: Option<&Active>, leg: Value, poll: i64) -> Active {
    let active = active_order(f).await;
    report_transfer(f, sent_for.unwrap_or(&active), &active, leg);
    poll_now(&f.app, at(poll)).await;
    let order_id = &active.order.order_id;
    let (state, _) = payment_and_reason(&f.app.pool, order_id).await;
    assert_eq!(state, "manual_review");
    let number = 400 + u64::try_from(poll).expect("a poll");
    let (status, body) = confirm_refund_address(f, order_id, number).await;
    assert_eq!(status, StatusCode::OK, "address: {body}");
    active
}

/// Keeps the order out of every poll up to this one.
async fn not_polled_before(f: &Fixture, active: &Active, poll: i64) {
    sqlx::query("UPDATE orders SET paykit_last_checked_at = $2 WHERE id = $1")
        .bind(uuid(&active.order.order_id))
        .bind(at(poll))
        .execute(&f.app.pool)
        .await
        .expect("checked");
}

/// The seller tries to give the transfer back on an order in review, or on one
/// whose review was abandoned.
async fn try_refund(f: &Fixture, active: &Active) -> (StatusCode, Value) {
    let order_id = &active.order.order_id;
    let (state, _) = payment_and_reason(&f.app.pool, order_id).await;
    if state == "manual_review" {
        try_resolve_review(f, order_id, "refunded").await
    } else {
        let number = 500 + u64::from(Uuid::new_v4().as_fields().1);
        record_usdt_refund(f, order_id, &new_refund_hash(), number).await
    }
}

/// A transfer that counts for another order is neither accepted nor refunded.
fn assert_refused((status, body): (StatusCode, Value), case: &str) {
    assert_eq!(status, StatusCode::CONFLICT, "{case}: {body}");
    let reason = &body["error"]["reason"];
    assert!(
        reason.is_null() || reason == "not_in_manual_review",
        "{case}: {body}"
    );
}

/// The transfer sent for `first` now pays `second` at Paykit. Here it counts
/// for the first one, so the second is unpaid and expires as usual.
async fn assert_pays_no_second_order(f: &Fixture, first: &Active, poll: i64, case: &str) {
    let second = active_order(f).await;
    report_paid_by_the_transfer_for(f, first, &second);
    let told = review_notices(f).await;
    poll_now(&f.app, at(poll)).await;
    assert_unpaid(f, &second, "awaiting_entitlement", case).await;
    assert_expires_unpaid(f, &second, case).await;
    assert_eq!(review_notices(f).await, told, "{case}");
}

/// The hash of a refund the seller sent.
fn new_refund_hash() -> String {
    format!("0x{0}{0}", Uuid::new_v4().simple())
}

async fn try_resolve_review(f: &Fixture, order_id: &str, outcome: &str) -> (StatusCode, Value) {
    let mut resolution = json!({ "outcome": outcome, "reason": "checked in my wallet" });
    if outcome == "refunded" {
        resolution["external_refund_reference"] = json!(new_refund_hash());
    }
    let key = Some(Uuid::new_v4());
    resolve_call(&f.app, &f.seller.token, order_id, key, &resolution).await
}

async fn resolve_review(f: &Fixture, order_id: &str, outcome: &str) {
    let (status, body) = try_resolve_review(f, order_id, outcome).await;
    assert_eq!(status, StatusCode::OK, "{outcome}: {body}");
}

/// A buyer can report one transfer for two orders. Once it has paid the
/// second, there is nothing to decide about the first: its review ends by
/// itself, also when the seller has closed it or the order was cancelled.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_late_transfer_that_pays_a_second_order_ends_the_review_on_the_first(pool: PgPool) {
    for case in ["open", "cancelled", "abandoned"] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let first = if case == "cancelled" {
            late_transfer_of_a_cancelled_order(&f).await
        } else {
            late_transfer_in_review(&f).await
        };
        let order_id = &first.order.order_id;
        if case == "abandoned" {
            resolve_review(&f, order_id, "abandoned").await;
        }
        let second = active_order(&f).await;
        report_paid_by_the_transfer_for(&f, &first, &second);
        // Paykit no longer shows on the first what it credited to the second.
        f.paykit.set_marketplace_status(
            first.invoice,
            nothing_observed(first.invoice, first.deadline),
        );
        poll_now(&f.app, at(2)).await;
        poll_now(&f.app, at(3)).await;

        assert_eq!(facts(&pool, &second.order.order_id).await.state, "paid");
        if case == "open" {
            assert_unpaid(&f, &first, "awaiting_entitlement", case).await;
            assert_expires_unpaid(&f, &first, case).await;
        }
        if case == "abandoned" {
            poll_now(&f.app, first.deadline + Duration::hours(24)).await;
        }
        assert_unpaid(&f, &first, "expired", case).await;
        let (terms, outcome): ((i64, String, i32), Option<String>) = {
            let row = payment_row(&pool, order_id).await;
            let outcome =
                sqlx::query_scalar("SELECT resolution_outcome FROM payments WHERE order_id = $1")
                    .bind(uuid(order_id))
                    .fetch_one(&pool)
                    .await
                    .expect("payment row");
            ((row.1, row.2, row.3), outcome)
        };
        let sats = i64::try_from(quoted_sats()).expect("sats");
        assert_eq!(terms, (sats, "SAT".into(), 0), "{case}");
        assert_eq!(outcome, None, "{case}");
        assert_eq!(
            review_notices(&f).await,
            1,
            "told of the review only: {case}"
        );
    }
}

/// The other order of arrival: the transfer has paid an order when it is
/// reported for an earlier one.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_transfer_that_paid_an_order_is_none_of_an_earlier_one(pool: PgPool) {
    for cancelled in [false, true] {
        let case = format!("cancelled {cancelled}");
        let f = fixture(pool.clone(), Setup::both()).await;
        let first = active_order(&f).await;
        if cancelled {
            cancel_order(&f, &first).await;
        }
        let second = active_order(&f).await;
        report_paid_by_the_transfer_for(&f, &first, &second);
        poll_now(&f.app, at(1)).await;
        assert_eq!(facts(&pool, &second.order.order_id).await.state, "paid");

        report_late_transfer(&f, &first, None);
        poll_now(&f.app, at(2)).await;
        if !cancelled {
            assert_unpaid(&f, &first, "awaiting_entitlement", &case).await;
            assert_expires_unpaid(&f, &first, &case).await;
        }
        assert_unpaid(&f, &first, "expired", &case).await;
        assert_eq!(review_notices(&f).await, 0, "{case}");
    }
}

/// The transfer already counts for the second order while that one waits for
/// its seller's confirmation.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_late_transfer_that_waits_at_a_second_orders_seller_ends_the_review_on_the_first(
    pool: PgPool,
) {
    let f = seller_fixture(pool.clone()).await;
    let first = late_transfer_in_review(&f).await;
    let second = active_order(&f).await;
    report_paid_by_the_transfer_for(&f, &first, &second);
    report_late_transfer(&f, &first, None);
    poll_now(&f.app, at(2)).await;
    poll_now(&f.app, at(3)).await;
    assert_eq!(
        facts(&pool, &second.order.order_id)
            .await
            .paykit_request_state
            .as_deref(),
        Some("awaiting_seller_confirmation")
    );
    assert_unpaid(&f, &first, "awaiting_entitlement", "the first").await;
}

/// Paykit no longer shows the transfer of an order in review, which says
/// nothing of where it went. The seller sees that and decides as before.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_review_whose_transfer_disappeared_stays_with_the_seller(pool: PgPool) {
    for (outcome, state) in [
        ("paid", "confirmed"),
        ("refunded", "confirmed"),
        ("abandoned", "expired"),
    ] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let active = late_transfer_in_review(&f).await;
        let order_id = &active.order.order_id;
        let review = ("manual_review".into(), Some("late_settlement".into()));
        let used_elsewhere =
            mismatched_usdt_status(&active, not_credited_leg("used_elsewhere", false));
        let nothing = nothing_observed(active.invoice, active.deadline);
        for (poll, status, disappeared) in [
            (2, Some(nothing.clone()), true),
            (3, None, false),
            (4, Some(used_elsewhere), true),
            (5, Some(nothing), true),
        ] {
            match status {
                Some(status) => f.paykit.set_marketplace_status(active.invoice, status),
                None => report_late_transfer(&f, &active, Some(PAYMENT_ADDRESS)),
            }
            poll_now(&f.app, at(poll)).await;
            assert_eq!(payment_and_reason(&pool, order_id).await, review);
            let view = read_order(&f, &f.seller.token, order_id).await;
            assert_eq!(view["payment_asset"], json!("USDT"), "poll {poll}");
            assert_eq!(
                view["paykit_observation"]["disappeared"],
                json!(disappeared),
                "poll {poll}"
            );
        }
        assert_eq!(review_notices(&f).await, 1, "{outcome}");
        resolve_review(&f, order_id, outcome).await;
        assert_eq!(payment_and_reason(&pool, order_id).await.0, state);
    }
}

/// The other way round: the seller gave the transfer back, or took it as the
/// payment of the first order, and only then it is reported for a second one.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_transfer_the_seller_refunded_or_accepted_pays_no_second_order(pool: PgPool) {
    for (outcome, confirms) in [("refunded", false), ("paid", false), ("refunded", true)] {
        let case = format!("{outcome}, seller confirms {confirms}");
        let f = if confirms {
            seller_fixture(pool.clone()).await
        } else {
            fixture(pool.clone(), Setup::both()).await
        };
        let first = late_transfer_in_review(&f).await;
        resolve_review(&f, &first.order.order_id, outcome).await;

        assert_pays_no_second_order(&f, &first, 2, &case).await;
    }
}

/// Paykit shows no confirmations of a transfer that waits for its credit. If it
/// already counts for another order, that is no payment on its way: the order
/// isn't marked, and the buyer can still cancel it.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_transfer_that_waits_for_its_credit_marks_no_second_order(pool: PgPool) {
    for outcome in ["refunded", "paid"] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let first = late_transfer_in_review(&f).await;
        resolve_review(&f, &first.order.order_id, outcome).await;
        let second = active_order(&f).await;
        let mut leg = usdt_leg(0, true, true, false);
        leg["tx_hash"] = json!(transfer_for(&first));
        f.paykit
            .set_marketplace_status(second.invoice, mismatched_usdt_status(&second, leg));
        poll_now(&f.app, at(2)).await;
        let state = facts(&pool, &second.order.order_id)
            .await
            .paykit_request_state;
        assert_eq!(state.as_deref(), Some("pending"), "{outcome}");
        cancel_order(&f, &second).await;
    }
}

/// One transaction can carry a transfer for each of several orders. Paykit
/// credits a transfer once and names its address on one order, so orders that
/// show the same hash can still have a transfer each. A transfer that wasn't
/// credited is not told apart from one that was: its address may be an old one.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn two_transfers_in_one_transaction_count_for_two_orders(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let mut leg = not_credited_leg("late", false);
    leg["payment_address"] = json!(PAYMENT_ADDRESS);
    let late = late_transfer_in_review(&f).await;
    let too = reviewed_order(&f, Some(&late), leg.clone(), 2).await;
    for order in [&late, &too] {
        resolve_review(&f, &order.order.order_id, "refunded").await;
    }

    let paid = [active_order(&f).await, active_order(&f).await];
    let unpaid = active_order(&f).await;
    for order in &paid {
        report_paid_by_the_transfer_for(&f, &paid[0], order);
    }
    poll_now(&f.app, at(3)).await;
    for order in &paid {
        assert_eq!(facts(&pool, &order.order.order_id).await.state, "paid");
    }
    report_transfer(&f, &paid[0], &unpaid, leg);
    poll_now(&f.app, at(4)).await;
    assert_unpaid(&f, &unpaid, "awaiting_entitlement", "a third").await;

    // Another amount is another transfer, also after a refund.
    let short = reviewed_order(&f, None, usdt_leg(1, false, true, false), 5).await;
    resolve_review(&f, &short.order.order_id, "refunded").await;
    let full = active_order(&f).await;
    report_paid_by_the_transfer_for(&f, &short, &full);
    poll_now(&f.app, at(6)).await;
    assert_eq!(facts(&pool, &full.order.order_id).await.state, "paid");
}

/// A status without an order's transfer, or with a second one, says nothing
/// about the address of the first. So two transfers in one transaction stay
/// apart, whichever of them Paykit doesn't show for a while.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_transfer_that_paykit_does_not_show_stays_apart_from_an_equal_one(pool: PgPool) {
    for (hides_decided, second, outcome) in [
        (false, false, "refunded"),
        (false, true, "paid"),
        (true, false, "paid"),
        (true, true, "refunded"),
    ] {
        let case = format!("hides the decided one {hides_decided}, second {second}");
        let f = fixture(pool.clone(), Setup::both()).await;
        let mut leg = not_credited_leg("late", false);
        leg["payment_address"] = json!(PAYMENT_ADDRESS);
        let decided = late_transfer_in_review(&f).await;
        let open = reviewed_order(&f, Some(&decided), leg.clone(), 2).await;

        let hidden = if hides_decided { &decided } else { &open };
        let status = if second {
            mismatched_usdt_status(hidden, usdt_leg(1, false, true, false))
        } else {
            nothing_observed(hidden.invoice, hidden.deadline)
        };
        f.paykit.set_marketplace_status(hidden.invoice, status);
        poll_now(&f.app, at(3)).await;
        resolve_review(&f, &decided.order.order_id, outcome).await;
        report_transfer(&f, &decided, hidden, leg);
        poll_now(&f.app, at(4)).await;

        let review = ("manual_review".into(), Some("late_settlement".into()));
        let order_id = &open.order.order_id;
        assert_eq!(payment_and_reason(&pool, order_id).await, review, "{case}");
        let (status, body) = try_refund(&f, &open).await;
        assert_eq!(status, StatusCode::OK, "{case}: {body}");
    }
}

/// The order a transfer did pay stays refundable, also when the seller
/// accepted it by hand.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn the_order_a_transfer_paid_can_still_be_refunded(pool: PgPool) {
    for paykit_paid_the_second in [true, false] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let first = late_transfer_in_review(&f).await;
        let second = active_order(&f).await;
        let (paid, other) = if paykit_paid_the_second {
            (&second, &first)
        } else {
            resolve_review(&f, &first.order.order_id, "paid").await;
            (&first, &second)
        };
        report_paid_by_the_transfer_for(&f, &first, &second);
        report_late_transfer(&f, &first, None);
        poll_now(&f.app, at(2)).await;
        poll_now(&f.app, at(3)).await;

        let case = format!("paykit paid the second {paykit_paid_the_second}");
        assert_unpaid(&f, other, "awaiting_entitlement", &case).await;
        let order_id = &paid.order.order_id;
        sqlx::query("UPDATE orders SET state = 'return_received' WHERE id = $1")
            .bind(uuid(order_id))
            .execute(&pool)
            .await
            .expect("returned");
        let (status, body) = confirm_refund_address(&f, order_id, 42).await;
        assert_eq!(status, StatusCode::OK, "address: {body}");
        let (status, body) = record_usdt_refund(&f, order_id, &new_refund_hash(), 43).await;
        assert_eq!(status, StatusCode::OK, "{case}: {body}");
    }
}

/// Between two reports the first order still shows what was true before: its
/// transfer has moved to the second order, and its address with it. The seller
/// can only close the review.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_transfer_that_moved_on_is_neither_accepted_nor_refunded(pool: PgPool) {
    for abandoned in [false, true] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let first = late_transfer_in_review(&f).await;
        let order_id = &first.order.order_id;
        if abandoned {
            resolve_review(&f, order_id, "abandoned").await;
        }
        not_polled_before(&f, &first, 3).await;
        let second = active_order(&f).await;
        report_paid_by_the_transfer_for(&f, &first, &second);
        poll_now(&f.app, at(2)).await;
        assert_eq!(facts(&pool, &second.order.order_id).await.state, "paid");
        let view = read_order(&f, &f.buyer.token, order_id).await;
        assert_eq!(view["payment_address"], json!(PAYMENT_ADDRESS));

        let case = format!("abandoned {abandoned}");
        assert_refused(try_refund(&f, &first).await, &case);
        if !abandoned {
            assert_refused(try_resolve_review(&f, order_id, "paid").await, &case);
            assert_eq!(facts(&pool, order_id).await.state, "pending_payment");
            resolve_review(&f, order_id, "abandoned").await;
        }
        report_late_transfer(&f, &first, None);
        poll_now(&f.app, at(5)).await;
        assert_refused(try_refund(&f, &first).await, &case);
        // No Bitcoin can come any more either.
        poll_now(&f.app, first.deadline + Duration::hours(24)).await;
        assert_unpaid(&f, &first, "expired", &case).await;
    }
}

/// A review the seller has closed waits a day for another payment before it
/// ends, also when the order takes USDT only. Once its transfer counts for
/// another order, no report on that transfer changes the order meanwhile.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_closed_review_follows_no_transfer_that_moved_on(pool: PgPool) {
    for bitcoin in [true, false] {
        let case = format!("takes Bitcoin {bitcoin}");
        let f = fixture(pool.clone(), Setup::both()).await;
        let assets = json!({ "bitcoin_enabled": bitcoin, "usdt_enabled": true });
        put_config(&f.app, &f.seller.token, assets).await;
        let first = late_transfer_in_review(&f).await;
        let order_id = &first.order.order_id;
        let sats = facts(&pool, order_id).await.paykit_total_sats;
        assert_eq!(sats.is_some(), bitcoin, "{case}");
        resolve_review(&f, order_id, "abandoned").await;
        not_polled_before(&f, &first, 3).await;
        let second = active_order(&f).await;
        report_paid_by_the_transfer_for(&f, &first, &second);
        poll_now(&f.app, at(2)).await;
        assert_eq!(facts(&pool, &second.order.order_id).await.state, "paid");

        let before = read_order(&f, &f.seller.token, order_id).await;
        assert_eq!(before["payment_finality"], json!("pending"), "{case}");
        let used_elsewhere =
            mismatched_usdt_status(&first, not_credited_leg("used_elsewhere", false));
        let nothing = nothing_observed(first.invoice, first.deadline);
        for (poll, status) in [(4, nothing), (5, used_elsewhere)] {
            f.paykit.set_marketplace_status(first.invoice, status);
            assert_eq!(poll_now(&f.app, at(poll)).await, 0, "{case}, poll {poll}");
            let after = read_order(&f, &f.seller.token, order_id).await;
            assert_eq!(after, before, "{case}, poll {poll}");
        }

        poll_now(&f.app, first.deadline + Duration::hours(24)).await;
        assert_unpaid(&f, &first, "expired", &case).await;
        assert_eq!(held_attempts(&pool, order_id).await, [], "{case}");
    }
}

/// A transfer on time that Paykit didn't credit goes to review at once. It
/// counts like any other.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_transfer_on_time_that_was_not_credited_counts_once(pool: PgPool) {
    let leg = || not_credited_leg("request_ended", true);
    for outcome in ["refunded", "paid"] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let first = reviewed_order(&f, None, leg(), 1).await;
        resolve_review(&f, &first.order.order_id, outcome).await;
        assert_pays_no_second_order(&f, &first, 2, outcome).await;
    }

    let f = fixture(pool.clone(), Setup::both()).await;
    let first = reviewed_order(&f, None, leg(), 1).await;
    not_polled_before(&f, &first, 2).await;
    let second = active_order(&f).await;
    report_paid_by_the_transfer_for(&f, &first, &second);
    poll_now(&f.app, at(2)).await;
    assert_eq!(facts(&pool, &second.order.order_id).await.state, "paid");
    assert_refused(try_refund(&f, &first).await, "paid the second");
}

/// Orders on Paykit v0.1 report a late transfer of the right amount as matched.
/// That is no credit.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_late_transfer_of_the_right_amount_is_no_credit(pool: PgPool) {
    let matched = || usdt_leg(1, true, false, false);
    let f = fixture(pool.clone(), Setup::both()).await;
    let first = reviewed_order(&f, None, matched(), 1).await;
    let second = reviewed_order(&f, Some(&first), matched(), 2).await;
    resolve_review(&f, &first.order.order_id, "refunded").await;
    assert_refused(try_refund(&f, &second).await, "refunded on the first");
    assert_pays_no_second_order(&f, &first, 3, "refunded on the first").await;

    // Closed without a refund, it counts for nothing.
    let f = fixture(pool.clone(), Setup::both()).await;
    let first = reviewed_order(&f, None, matched(), 1).await;
    resolve_review(&f, &first.order.order_id, "abandoned").await;
    let leg = not_credited_leg("late", false);
    let second = reviewed_order(&f, Some(&first), leg, 2).await;
    let (status, body) = try_refund(&f, &second).await;
    assert_eq!(status, StatusCode::OK, "abandoned on the first: {body}");
}

/// Paykit can still credit the transfer to the order it waits on, as after the
/// seller connected it again. From then on it counts there.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_transfer_credited_during_the_review_counts_there(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let leg = not_credited_leg("seller_disconnected", true);
    let first = reviewed_order(&f, None, leg, 1).await;
    report_paid_by_the_transfer_for(&f, &first, &first);
    poll_now(&f.app, at(2)).await;
    let second = active_order(&f).await;
    report_transfer(&f, &first, &second, not_credited_leg("late", false));
    poll_now(&f.app, at(3)).await;
    assert_unpaid(&f, &second, "awaiting_entitlement", "the second").await;
}

/// Two refunds of one transfer, recorded at the same time: the second waits for
/// the first and sees it. The reviews are closed, so no listing is locked.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn one_transfer_is_not_refunded_on_two_orders_at_once(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let first = late_transfer_in_review(&f).await;
    let leg = not_credited_leg("late", false);
    let second = reviewed_order(&f, Some(&first), leg, 2).await;
    for order in [&first, &second] {
        resolve_review(&f, &order.order.order_id, "abandoned").await;
    }

    let (holder, holder_pid) = hold(&pool, "LOCK TABLE events IN EXCLUSIVE MODE").await;
    let second_go = Notify::new();
    let refund_first = try_refund(&f, &first);
    let refund_second = async {
        second_go.notified().await;
        try_refund(&f, &second).await
    };
    let release = async {
        let waiting = wait_until_blocked_by(&pool, &[holder_pid], &[]).await;
        second_go.notify_one();
        wait_until_blocked_by(&pool, &[holder_pid, waiting], &[waiting]).await;
        holder.commit().await.expect("release");
    };
    let ((status, body), refused, ()) = tokio::join!(refund_first, refund_second, release);
    assert_eq!(status, StatusCode::OK, "the first: {body}");
    assert_refused(refused, "the second");
}

/// A refund that isn't finished yet and a report that would settle another
/// order with the same transfer.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_transfer_pays_no_order_while_it_is_refunded_on_another(pool: PgPool) {
    for confirms in [false, true] {
        let f = if confirms {
            seller_fixture(pool.clone()).await
        } else {
            fixture(pool.clone(), Setup::both()).await
        };
        let first = late_transfer_in_review(&f).await;
        let second = active_order(&f).await;
        report_paid_by_the_transfer_for(&f, &first, &second);

        let (holder, holder_pid) = hold(
            &pool,
            "LOCK TABLE paykit_manual_resolutions IN EXCLUSIVE MODE",
        )
        .await;
        let (poll_go, polled) = (Notify::new(), Notify::new());
        let refund = try_refund(&f, &first);
        let poll = async {
            poll_go.notified().await;
            poll_now(&f.app, at(2)).await;
            polled.notify_one();
        };
        let release = async {
            let waiting = [wait_until_blocked_by(&pool, &[holder_pid], &[]).await];
            poll_go.notify_one();
            tokio::select! {
                _ = wait_until_blocked_by(&pool, &waiting, &waiting) => {}
                () = polled.notified() => {}
            }
            holder.commit().await.expect("release");
        };
        let ((status, body), (), ()) = tokio::join!(refund, poll, release);
        assert_eq!(status, StatusCode::OK, "the refund: {body}");
        let case = format!("seller confirms {confirms}");
        assert_unpaid(&f, &second, "awaiting_entitlement", &case).await;
    }
}

/// The transfer is refunded on the first order after a report was read for the
/// second and before it is applied. The next report finds it gone.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_transfer_refunded_while_a_report_is_applied_pays_nothing(pool: PgPool) {
    for case in ["automatic", "the seller confirms", "bitcoin beside it"] {
        let f = if case == "the seller confirms" {
            seller_fixture(pool.clone()).await
        } else {
            fixture(pool.clone(), Setup::both()).await
        };
        let first = late_transfer_in_review(&f).await;
        not_polled_before(&f, &first, 9).await;
        let second = active_order(&f).await;
        report_paid_by_the_transfer_for(&f, &first, &second);
        if case == "bitcoin beside it" {
            let mut leg = usdt_leg(1, true, true, false);
            leg["tx_hash"] = json!(transfer_for(&first));
            f.paykit
                .set_marketplace_status(second.invoice, bitcoin_beside(&second, Some(leg), "USDT"));
        }

        // Not the order row: the poll skips an order that is locked.
        let row = format!(
            "SELECT id FROM payments WHERE order_id = '{}' FOR UPDATE",
            second.order.order_id
        );
        let (holder, holder_pid) = hold(&pool, &row).await;
        let poll = poll_now(&f.app, at(2));
        let refund = async {
            wait_until_blocked_by(&pool, &[holder_pid], &[]).await;
            let (status, body) = try_refund(&f, &first).await;
            assert_eq!(status, StatusCode::OK, "{case}, the refund: {body}");
            holder.commit().await.expect("release");
        };
        tokio::join!(poll, refund);
        assert_unpaid(&f, &second, "awaiting_entitlement", case).await;
        poll_now(&f.app, at(3)).await;
        if case == "bitcoin beside it" {
            assert_paid_with_bitcoin(&f, &second, case).await;
        } else {
            assert_unpaid(&f, &second, "awaiting_entitlement", case).await;
        }
    }
}

/// Takes a lock and keeps it; returns the transaction that does and its backend
/// pid.
async fn hold(pool: &PgPool, lock: &str) -> (sqlx::Transaction<'static, sqlx::Postgres>, i32) {
    let mut tx = pool.begin().await.expect("holder transaction");
    let pid = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *tx)
        .await
        .expect("holder backend");
    sqlx::query(lock).execute(&mut *tx).await.expect("hold it");
    (tx, pid)
}

/// The second order waits for its seller on a credit that Paykit takes back.
/// The transfer is then refunded on the first one.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_seller_does_not_confirm_a_transfer_that_was_refunded_on_another_order(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    let first = late_transfer_in_review(&f).await;
    not_polled_before(&f, &first, 9).await;
    let second = active_order(&f).await;
    let order_id = &second.order.order_id;
    report_paid_by_the_transfer_for(&f, &first, &second);
    poll_now(&f.app, at(2)).await;
    report_transfer(&f, &first, &second, usdt_leg(1, true, false, false));
    poll_now(&f.app, at(3)).await;
    let (status, body) = try_refund(&f, &first).await;
    assert_eq!(status, StatusCode::OK, "not credited any more: {body}");

    let (status, body) = confirm(&f, &f.seller.token, order_id).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(
        body["error"]["reason"],
        json!("confirmation_observation_mismatch")
    );
    let stored = facts(&pool, order_id).await;
    assert_eq!(
        (
            stored.state.as_str(),
            stored.paykit_request_state.as_deref()
        ),
        ("pending_payment", Some("awaiting_seller_confirmation"))
    );
}

/// An order in review from before the service kept Paykit's word is decided on
/// like any other: its transfer counts for one order.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_order_reviewed_before_paykits_word_was_kept_is_decided_like_any_other(pool: PgPool) {
    for case in ["refunded", "paid", "moved on"] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let first = late_transfer_in_review(&f).await;
        let order_id = &first.order.order_id;
        sqlx::query(
            "UPDATE orders SET paykit_observation = paykit_observation - 'credited' WHERE id = $1",
        )
        .bind(uuid(order_id))
        .execute(&pool)
        .await
        .expect("an old row");
        if case == "moved on" {
            not_polled_before(&f, &first, 3).await;
            let second = active_order(&f).await;
            report_paid_by_the_transfer_for(&f, &first, &second);
            poll_now(&f.app, at(2)).await;
            assert_eq!(facts(&pool, &second.order.order_id).await.state, "paid");
            assert_refused(try_refund(&f, &first).await, case);
        } else {
            resolve_review(&f, order_id, case).await;
            assert_pays_no_second_order(&f, &first, 2, case).await;
        }
    }
}

/// An order that settled without a review was credited, also one from before the
/// service kept that word.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_order_settled_before_paykits_word_was_kept_can_be_refunded(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let paid = [active_order(&f).await, active_order(&f).await];
    for order in &paid {
        report_paid_by_the_transfer_for(&f, &paid[0], order);
    }
    poll_now(&f.app, at(1)).await;
    sqlx::query(
        "UPDATE orders SET state = 'return_received', \
         paykit_observation = paykit_observation - 'credited'",
    )
    .execute(&pool)
    .await
    .expect("old rows");
    for (order, number) in paid.iter().zip([42, 44]) {
        let order_id = &order.order.order_id;
        let (status, body) = confirm_refund_address(&f, order_id, number).await;
        assert_eq!(status, StatusCode::OK, "address: {body}");
        let hash = new_refund_hash();
        let (status, body) = record_usdt_refund(&f, order_id, &hash, number + 1).await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
}

/// A hash is the same transfer in upper and in lower case.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_transfer_is_recognized_whatever_the_case_of_its_hash(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let first = late_transfer_in_review(&f).await;
    resolve_review(&f, &first.order.order_id, "refunded").await;
    let second = active_order(&f).await;
    let mut leg = usdt_leg(1, true, true, false);
    leg["tx_hash"] = json!(transfer_for(&first).to_uppercase().replace("0X", "0x"));
    f.paykit.set_marketplace_status(
        second.invoice,
        usdt_status(second.invoice, second.deadline, leg),
    );
    poll_now(&f.app, at(2)).await;
    assert_unpaid(&f, &second, "awaiting_entitlement", "the second").await;
}

/// Bitcoin came too. It pays the order, whatever Paykit names as first, and the
/// transfer is no money on the other rail.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn bitcoin_beside_a_transfer_that_counts_elsewhere_pays_alone(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let first = late_transfer_in_review(&f).await;
    resolve_review(&f, &first.order.order_id, "refunded").await;
    let second = active_order(&f).await;
    let mut leg = usdt_leg(1, true, true, false);
    leg["tx_hash"] = json!(transfer_for(&first));
    f.paykit
        .set_marketplace_status(second.invoice, bitcoin_beside(&second, Some(leg), "USDT"));
    for poll in [2, 3] {
        poll_now(&f.app, at(poll)).await;
        assert_paid_with_bitcoin(&f, &second, "the second").await;
    }
    let held = held_attempts(&pool, &second.order.order_id).await;
    assert_eq!(held, []);
}

/// Bitcoin comes with or after a review whose transfer then paid another order.
/// It pays this one, unless an operator has it already or the seller closed the
/// review: then it is an operator's, once.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn bitcoin_beside_a_review_that_ended_counts_as_usual(pool: PgPool) {
    for (case, abandoned, before) in [
        ("new", false, None),
        ("cancelled, in no block for a day", false, Some("detected")),
        ("cancelled, still watched", false, Some("undetected")),
        ("cancelled, watched to the end", false, Some("undetected")),
        ("with an operator", false, None),
        ("abandoned", true, None),
        ("abandoned, comes later", true, Some("undetected")),
        ("abandoned, in no block for a day", true, Some("detected")),
    ] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let first = if case.starts_with("cancelled") {
            late_transfer_of_a_cancelled_order(&f).await
        } else {
            late_transfer_in_review(&f).await
        };
        let order_id = &first.order.order_id;
        if abandoned {
            resolve_review(&f, order_id, "abandoned").await;
        }
        if case == "with an operator" {
            let mut leg = not_credited_leg("late", false);
            leg["tx_hash"] = json!(transfer_for(&first));
            f.paykit
                .set_marketplace_status(first.invoice, bitcoin_beside(&first, Some(leg), "BTC"));
            poll_now(&f.app, at(2)).await;
        }
        if case.starts_with("cancelled, ") && case.contains("watched") {
            // As after a cancellation while the request was prepared, if Paykit
            // had published it. No operator has anything of it.
            let state = if case.ends_with("still watched") {
                "watching"
            } else {
                "closed_unpaid"
            };
            record_released_request(&pool, order_id, state).await;
        }
        let with_operator_since = facts(&pool, order_id).await.paykit_second_rail_at;
        not_polled_before(&f, &first, 4).await;
        let second = active_order(&f).await;
        report_paid_by_the_transfer_for(&f, &first, &second);
        poll_now(&f.app, at(3)).await;
        assert_eq!(facts(&pool, &second.order.order_id).await.state, "paid");

        let mut poll = at(6);
        if let Some(payment_state) = before {
            let mut status = nothing_observed(first.invoice, first.deadline);
            status["payment_state"] = json!(payment_state);
            if payment_state == "detected" {
                status["bitcoin"] = bitcoin_leg(0, true);
                poll = first.deadline + Duration::hours(25);
            }
            f.paykit.set_marketplace_status(first.invoice, status);
            poll_now(&f.app, poll).await;
        }
        f.paykit
            .set_marketplace_status(first.invoice, bitcoin_beside(&first, None, "BTC"));
        for n in 1..=3 {
            poll_now(&f.app, poll + Duration::minutes(5 * n)).await;
        }
        let held: Vec<(String, Option<String>, Value)> = sqlx::query_as(
            "SELECT state, review_reason, observation->'paid_asset' \
             FROM paykit_superseded_attempts \
             WHERE order_id = $1 AND state NOT IN ('watching', 'closed_unpaid')",
        )
        .bind(uuid(order_id))
        .fetch_all(&pool)
        .await
        .expect("held attempts");
        if !abandoned && with_operator_since.is_none() {
            assert_paid_with_bitcoin(&f, &first, case).await;
            assert_eq!(held, [], "{case}");
            continue;
        }
        let beside = if abandoned {
            Value::Null
        } else {
            json!("USDT")
        };
        let operator = (
            "needs_review".into(),
            Some("payment_settled".into()),
            beside,
        );
        assert_eq!(held, [operator], "{case}");
        poll_now(&f.app, first.deadline + Duration::hours(26)).await;
        if !abandoned {
            let since = facts(&pool, order_id).await.paykit_second_rail_at;
            assert_eq!(since, with_operator_since, "told once: {case}");
            assert_unpaid(&f, &first, "awaiting_entitlement", case).await;
            assert_expires_unpaid(&f, &first, case).await;
        }
        assert_unpaid(&f, &first, "expired", case).await;
    }
}

/// A second transfer comes with the end of a review whose first one paid another
/// order. It counts like Bitcoin: as if it had come alone, or for an operator
/// once the seller has closed the review or an operator has a payment. That is
/// so after the last poll for a new payment as well. If the second one counts
/// elsewhere too, nothing paid the order.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn another_transfer_at_the_end_of_a_review_counts_as_usual(pool: PgPool) {
    const REVIEWS: [&str; 4] = ["open", "cancelled", "abandoned", "with an operator"];
    for n in 0..24_usize {
        let review = REVIEWS[n % 4];
        let late = n / 4 % 2 == 1;
        let transfer = ["in a block", "in no block at first", "counts elsewhere"][n / 8];
        let case = format!("{review}, {transfer}, after the last poll {late}");
        let f = fixture(pool.clone(), Setup::both()).await;
        let first = if review == "cancelled" {
            late_transfer_of_a_cancelled_order(&f).await
        } else {
            late_transfer_in_review(&f).await
        };
        let order_id = &first.order.order_id;
        if review == "abandoned" {
            resolve_review(&f, order_id, "abandoned").await;
        }
        let mut held = vec![];
        if review == "with an operator" {
            let mut leg = not_credited_leg("late", false);
            leg["tx_hash"] = json!(transfer_for(&first));
            f.paykit
                .set_marketplace_status(first.invoice, bitcoin_beside(&first, Some(leg), "BTC"));
            poll_now(&f.app, at(2)).await;
            held.push(BTC_TXID.to_owned());
        }
        assert_eq!(with_operator(&pool, order_id).await, held, "{case}");
        not_polled_before(&f, &first, 5).await;
        let paid = |active: &Active, transfer: String| {
            let mut leg = usdt_leg(1, true, true, false);
            leg["tx_hash"] = json!(transfer);
            let status = usdt_status(active.invoice, active.deadline, leg);
            f.paykit.set_marketplace_status(active.invoice, status);
        };
        let second = active_order(&f).await;
        paid(&second, transfer_for(&first));
        if transfer == "counts elsewhere" {
            let third = active_order(&f).await;
            paid(&third, second_transfer_for(&first));
            poll_now(&f.app, at(4)).await;
            assert_eq!(facts(&pool, &third.order.order_id).await.state, "paid");
        }
        poll_now(&f.app, at(4)).await;
        assert_eq!(facts(&pool, &second.order.order_id).await.state, "paid");

        let end = first.deadline + Duration::hours(25);
        let mut poll = if late { end } else { at(6) };
        if transfer == "in no block at first" {
            let mut leg = usdt_leg(0, true, true, false);
            leg["tx_hash"] = json!(second_transfer_for(&first));
            let mut status = mismatched_usdt_status(&first, leg);
            status["payment_state"] = json!("detected");
            f.paykit.set_marketplace_status(first.invoice, status);
            poll_now(&f.app, poll).await;
            assert_eq!(with_operator(&pool, order_id).await, held, "{case}");
            poll += Duration::minutes(5);
        }
        let mut leg = not_credited_leg("late", false);
        leg["tx_hash"] = json!(second_transfer_for(&first));
        f.paykit
            .set_marketplace_status(first.invoice, mismatched_usdt_status(&first, leg));
        for n in 0..3 {
            poll_now(&f.app, poll + Duration::minutes(5 * n)).await;
        }
        let ordinary = matches!(review, "open" | "cancelled");
        if transfer != "counts elsewhere" && ordinary {
            let expected = ("manual_review".into(), Some("late_settlement".into()));
            assert_eq!(
                payment_and_reason(&pool, order_id).await,
                expected,
                "{case}"
            );
            let view = read_order(&f, &f.seller.token, order_id).await;
            assert_eq!(
                view["paykit_observation"]["txid"],
                json!(second_transfer_for(&first))
            );
            assert_eq!(held_attempts(&pool, order_id).await, [], "{case}");
            continue;
        }
        if transfer != "counts elsewhere" {
            held.insert(0, second_transfer_for(&first));
        }
        assert_eq!(with_operator(&pool, order_id).await, held, "{case}");
        poll_now(&f.app, end + Duration::hours(1)).await;
        assert_eq!(with_operator(&pool, order_id).await, held, "{case}");
        let cancelled = facts(&pool, order_id).await.state == "cancelled";
        assert_eq!(cancelled, matches!(review, "cancelled" | "abandoned"));
        if !cancelled {
            assert_unpaid(&f, &first, "awaiting_entitlement", &case).await;
            assert_expires_unpaid(&f, &first, &case).await;
        }
        assert_unpaid(&f, &first, "expired", &case).await;
    }

    // On a request chosen after a refusal, a review that ends without a payment
    // keeps the item no longer than that request does, also while a transfer is
    // in no block.
    for (pending, left, passed) in [(true, 3600, false), (true, 600, true), (false, 600, true)] {
        let case = format!("after a refusal, pending {pending}, limit passed {passed}");
        let f = fixture(pool.clone(), Setup::both()).await;
        let first = active_order(&f).await;
        let order_id = first.order.order_id.clone();
        assert_eq!(refuse(&f, &first, at(1)).await, 1, "{case}");
        let kept = shorten_hold(&f, &order_id, left).await;
        let retry = bind_again(&f, first.order).await;
        let limit = kept.min(full_bind_hold(&pool, &order_id).await);
        report_late_transfer(&f, &retry, Some(PAYMENT_ADDRESS));
        poll_now(&f.app, at(2)).await;
        assert_eq!(
            payment_and_reason(&pool, &order_id).await.0,
            "manual_review",
            "{case}"
        );
        not_polled_before(&f, &retry, 5).await;
        let other = active_order(&f).await;
        report_paid_by_the_transfer_for(&f, &retry, &other);
        poll_now(&f.app, at(4)).await;
        assert_eq!(facts(&pool, &other.order.order_id).await.state, "paid");

        let status = if pending {
            let mut leg = usdt_leg(0, true, true, false);
            leg["tx_hash"] = json!(second_transfer_for(&retry));
            let mut status = mismatched_usdt_status(&retry, leg);
            status["payment_state"] = json!("detected");
            status
        } else {
            nothing_observed(retry.invoice, retry.deadline)
        };
        f.paykit.set_marketplace_status(retry.invoice, status);
        // As if a payment seen earlier had kept the item past the limit.
        sqlx::query(
            "UPDATE orders SET hold_expires_at = $2, paykit_last_checked_at = NULL WHERE id = $1",
        )
        .bind(uuid(&order_id))
        .bind(limit + Duration::days(1))
        .execute(&pool)
        .await
        .expect("due");
        let end = limit + Duration::seconds(if passed { 60 } else { -60 });
        poll_now(&f.app, end).await;
        expire_due_payment_windows(&f.app.state, end)
            .await
            .expect("expiry runs");
        let state = facts(&pool, &order_id).await.state;
        if passed {
            assert_eq!(state, "cancelled", "{case}");
        } else {
            assert_eq!(state, "pending_payment", "{case}");
            assert_eq!(
                hold_expires_at(&pool, &order_id).await,
                Some(limit),
                "{case}"
            );
        }
    }
}

/// What is there of the order's own when its review ends.
#[derive(Clone, Copy, Debug)]
enum Money {
    Bitcoin,
    BitcoinInNoBlock,
    AnotherTransfer,
}

/// Ends the review of `active` at `now` with a payment there, when only that
/// review still kept the item. The sweeps come right after the poll, as in the
/// worker. The order ends paid.
async fn assert_payment_keeps_the_item(
    f: &Fixture,
    active: &Active,
    seller_confirms: bool,
    money: Money,
    now: DateTime<Utc>,
    case: &str,
) {
    let order_id = &active.order.order_id;
    let poll_and_sweep = |now| async move {
        poll_now(&f.app, now).await;
        expire_due_payment_windows(&f.app.state, now)
            .await
            .expect("expiry runs");
        expire_due_reservations(&f.app.pool, now)
            .await
            .expect("sweep");
    };
    assert_eq!(
        payment_and_reason(&f.app.pool, order_id).await.0,
        "manual_review",
        "{case}"
    );
    let hold = hold_expires_at(&f.app.pool, order_id).await;
    assert!(hold.is_none_or(|hold| hold <= now), "{case}: {hold:?}");

    let mut paid = bitcoin_beside(active, None, "BTC");
    if matches!(money, Money::AnotherTransfer) {
        let mut leg = usdt_leg(1, true, true, false);
        leg["tx_hash"] = json!(second_transfer_for(active));
        paid = usdt_status(active.invoice, active.deadline, leg);
    }
    let mut status = paid.clone();
    if matches!(money, Money::BitcoinInNoBlock) {
        status["payment_state"] = json!("detected");
        status["bitcoin"] = bitcoin_leg(0, true);
        status["paid_asset"] = Value::Null;
    }
    f.paykit.set_marketplace_status(active.invoice, status);
    poll_and_sweep(now).await;
    let stored: (String, String, bool) = sqlx::query_as(
        "SELECT o.state, o.paykit_request_state, COALESCE(r.status = 'active', o.stock_held) \
         FROM orders o LEFT JOIN reservations r ON r.listing_aggregate_id = o.auction_aggregate_id \
         WHERE o.id = $1",
    )
    .bind(uuid(order_id))
    .fetch_one(&f.app.pool)
    .await
    .expect("order row");
    let (state, request_state) = match (seller_confirms, money) {
        (true, _) => ("pending_payment", "awaiting_seller_confirmation"),
        (false, Money::BitcoinInNoBlock) => ("pending_payment", "detected"),
        (false, _) => ("paid", "confirmed"),
    };
    let held = state == "pending_payment";
    assert_eq!(stored, (state.into(), request_state.into(), held), "{case}");

    f.paykit.set_marketplace_status(active.invoice, paid);
    poll_and_sweep(now + Duration::minutes(10)).await;
    if seller_confirms {
        let (status, body) = confirm(f, &f.seller.token, order_id).await;
        assert_eq!(status, StatusCode::OK, "{case}: {body}");
    }
    if matches!(money, Money::AnotherTransfer) {
        let stored = facts(&f.app.pool, order_id).await;
        assert_eq!(stored.state, "paid", "{case}");
        assert_eq!(stored.payment_asset.as_deref(), Some("USDT"), "{case}");
    } else {
        assert_paid_with_bitcoin(f, active, case).await;
    }
}

/// A payment is there when a review ends, and the payment window is long over.
/// It counts in the same poll, so no sweep releases the item before that.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_payment_at_the_end_of_a_review_keeps_the_item(pool: PgPool) {
    const MONEY: [Money; 3] = [
        Money::Bitcoin,
        Money::BitcoinInNoBlock,
        Money::AnotherTransfer,
    ];
    for n in 0..36_usize {
        let [auction, seller_confirms] = [1, 2].map(|bit| n & bit != 0);
        let money = MONEY[n / 4 % 3];
        let hold = ["over", "over for days", "none"][n / 12];
        let case =
            format!("{money:?}, auction {auction}, seller confirms {seller_confirms}, hold {hold}");
        let f = if seller_confirms {
            seller_fixture(pool.clone()).await
        } else {
            fixture(pool.clone(), Setup::both()).await
        };
        let first = if auction {
            active_auction_order(&f, n as u64).await
        } else {
            active_order(&f).await
        };
        report_late_transfer(&f, &first, None);
        poll_now(&f.app, at(1)).await;
        not_polled_before(&f, &first, 4).await;
        let second = active_order(&f).await;
        report_paid_by_the_transfer_for(&f, &first, &second);
        poll_now(&f.app, at(3)).await;

        let mut now = first.deadline + Duration::hours(2);
        if hold == "over for days" {
            now += Duration::days(3);
        }
        if hold == "none" {
            sqlx::query("UPDATE orders SET hold_expires_at = NULL WHERE id = $1")
                .bind(uuid(&first.order.order_id))
                .execute(&pool)
                .await
                .expect("no hold");
        }
        assert_payment_keeps_the_item(&f, &first, seller_confirms, money, now, &case).await;
    }
}

/// The review ends in one step with the payment. When the payment fails, the
/// order is still in review, and the next poll does both.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_review_ends_only_together_with_the_bitcoin_that_is_there(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let first = late_transfer_in_review(&f).await;
    let order_id = &first.order.order_id;
    not_polled_before(&f, &first, 4).await;
    let second = active_order(&f).await;
    report_paid_by_the_transfer_for(&f, &first, &second);
    poll_now(&f.app, at(3)).await;

    sqlx::raw_sql(
        "CREATE FUNCTION fail_payment() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN RAISE EXCEPTION 'the payment fails'; END $$; \
         CREATE TRIGGER fail_payment BEFORE UPDATE ON payments \
         FOR EACH ROW WHEN (NEW.state = 'confirmed') EXECUTE FUNCTION fail_payment();",
    )
    .execute(&pool)
    .await
    .expect("fault trigger");
    f.paykit
        .set_marketplace_status(first.invoice, bitcoin_beside(&first, None, "BTC"));
    poll_now(&f.app, at(5)).await;
    assert_eq!(
        payment_and_reason(&pool, order_id).await,
        ("manual_review".into(), Some("late_settlement".into()))
    );
    let stored = facts(&pool, order_id).await;
    assert_eq!(stored.payment_asset.as_deref(), Some("USDT"));

    sqlx::query("DROP TRIGGER fail_payment ON payments")
        .execute(&pool)
        .await
        .expect("fault trigger dropped");
    poll_now(&f.app, at(6)).await;
    assert_paid_with_bitcoin(&f, &first, "the next poll").await;
}

/// The seller let their day to confirm a transfer pass, which leaves the order
/// in review without a hold. The transfer then counts for another order.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_payment_keeps_the_item_after_the_sellers_day_ran_out(pool: PgPool) {
    for (n, auction, money) in [
        (1, false, Money::Bitcoin),
        (2, false, Money::BitcoinInNoBlock),
        (3, true, Money::Bitcoin),
        (4, true, Money::BitcoinInNoBlock),
        (5, true, Money::AnotherTransfer),
    ] {
        let case = format!("{money:?}, auction {auction}");
        let f = seller_fixture(pool.clone()).await;
        let first = late_transfer_in_review(&f).await;
        not_polled_before(&f, &first, 9).await;
        let second = if auction {
            active_auction_order(&f, n).await
        } else {
            active_order(&f).await
        };
        report_paid_by_the_transfer_for(&f, &first, &second);
        poll_now(&f.app, at(2)).await;
        report_transfer(&f, &first, &second, usdt_leg(1, true, false, false));
        poll_now(&f.app, at(3)).await;
        let (status, body) = try_refund(&f, &first).await;
        assert_eq!(status, StatusCode::OK, "{case}: {body}");

        let now = at(4) + Duration::hours(24);
        let routed = marketplace_service::bitcoin_review::route_due_seller_confirmation_windows(
            &f.app.state,
            now,
        )
        .await
        .expect("window reaper runs");
        assert_eq!(routed, 1, "{case}");
        let hold = hold_expires_at(&pool, &second.order.order_id).await;
        assert_eq!(hold, None, "{case}");
        assert_payment_keeps_the_item(&f, &second, true, money, now, &case).await;
    }
}

/// The transfer came after the order had ended, so its review is still polled
/// when polls for late payments have stopped, 14 days after the deadline. A
/// payment that is there when the review ends counts all the same, and one that
/// waits for a block is waited for.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_payment_counts_when_a_review_ends_after_the_last_poll_for_it(pool: PgPool) {
    for (bitcoin, in_no_block_at_first) in
        [(true, false), (true, true), (false, false), (false, true)]
    {
        let case = format!("Bitcoin {bitcoin}, in no block at first {in_no_block_at_first}");
        let f = fixture(pool.clone(), Setup::both()).await;
        let first = active_order(&f).await;
        let order_id = &first.order.order_id;
        cancel_order(&f, &first).await;
        report_late_transfer(&f, &first, None);
        poll_now(&f.app, first.deadline + Duration::hours(1)).await;
        let review = payment_and_reason(&pool, order_id).await;
        assert_eq!(review.0, "manual_review", "{case}");
        let second = active_order(&f).await;
        report_paid_by_the_transfer_for(&f, &first, &second);
        poll_now(&f.app, at(2)).await;
        assert_eq!(facts(&pool, &second.order.order_id).await.state, "paid");

        let last = first.deadline + Duration::days(14);
        let other_leg = |confirmations| {
            let mut leg = usdt_leg(confirmations, true, false, false);
            leg["tx_hash"] = json!(second_transfer_for(&first));
            leg
        };
        if in_no_block_at_first {
            let mut status = nothing_observed(first.invoice, first.deadline);
            status["payment_state"] = json!("detected");
            if bitcoin {
                status["bitcoin"] = bitcoin_leg(0, true);
            } else {
                status["usdt_arbitrum"] = other_leg(0);
            }
            f.paykit.set_marketplace_status(first.invoice, status);
            poll_now(&f.app, last).await;
            assert_eq!(payment_and_reason(&pool, order_id).await, review, "{case}");
        }
        let status = if bitcoin {
            bitcoin_beside(&first, None, "BTC")
        } else {
            mismatched_usdt_status(&first, other_leg(1))
        };
        f.paykit.set_marketplace_status(first.invoice, status);
        for minutes in [10, 20, 30] {
            poll_now(&f.app, last + Duration::minutes(minutes)).await;
        }
        let stored = facts(&pool, order_id).await;
        assert_eq!(stored.state, "paid", "{case}");
        let paid_in = if bitcoin { "BTC" } else { "USDT" };
        assert_eq!(stored.payment_asset.as_deref(), Some(paid_in), "{case}");
        assert_eq!(held_attempts(&pool, order_id).await, [], "{case}");
    }
}

/// Bitcoin that is confirmed while the seller still owes the USDT is held for an
/// operator, as after a settled payment.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn bitcoin_beside_an_unrefunded_transfer_is_held_for_an_operator(pool: PgPool) {
    for abandoned in [false, true] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let active = late_transfer_in_review(&f).await;
        let order_id = &active.order.order_id;
        if abandoned {
            resolve_review(&f, order_id, "abandoned").await;
        }
        let before = payment_and_reason(&pool, order_id).await;
        let mut leg = not_credited_leg("late", false);
        leg["tx_hash"] = json!(transfer_for(&active));
        leg["payment_address"] = json!(PAYMENT_ADDRESS);
        f.paykit.set_marketplace_status(
            active.invoice,
            status_body(
                active.invoice,
                active.deadline,
                StatusSpec {
                    payment_state: "confirmed",
                    bitcoin: Some(bitcoin_leg(3, true)),
                    usdt: Some(leg),
                    paid_asset: Some("BTC"),
                },
            ),
        );
        for poll in [2, 3] {
            poll_now(&f.app, at(poll)).await;
            assert_eq!(
                held_attempts(&pool, order_id).await,
                [("needs_review".into(), Some("payment_settled".into()))],
                "abandoned {abandoned}, poll {poll}"
            );
        }
        assert_eq!(payment_and_reason(&pool, order_id).await, before);
        let (status, body) = try_refund(&f, &active).await;
        assert_eq!(status, StatusCode::OK, "abandoned {abandoned}: {body}");
    }
}

fn report_second_transfer(f: &Fixture, active: &Active) {
    let mut leg = usdt_leg(1, true, true, true);
    leg["tx_hash"] = json!(second_transfer_for(active));
    let status = usdt_status(active.invoice, active.deadline, leg);
    f.paykit.set_marketplace_status(active.invoice, status);
}

/// After an operator refunds the second transfer, the seller still owes the first.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_seller_cannot_reuse_an_operator_refund_on_the_same_request(pool: PgPool) {
    for abandoned in [false, true] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let active = late_transfer_in_review(&f).await;
        let order_id = &active.order.order_id;
        if abandoned {
            resolve_review(&f, order_id, "abandoned").await;
        }
        report_second_transfer(&f, &active);
        poll_now(&f.app, at(2)).await;
        assert_eq!(
            with_operator(&pool, order_id).await,
            [second_transfer_for(&active)]
        );
        operator_refunds(&pool, order_id).await;
        let resolved = released_requests(&pool, order_id).await;
        let hash = resolved[0]["resolution_note"]
            .as_str()
            .expect("operator refund");
        // On the manual path a third transfer reopens the entry and moves the
        // operator's refund into held_before. On the abandoned path it is current.
        if !abandoned {
            let mut leg = not_credited_leg("late", false);
            leg["tx_hash"] = json!(new_refund_hash());
            f.paykit
                .set_marketplace_status(active.invoice, mismatched_usdt_status(&active, leg));
            poll_now(&f.app, at(3)).await;
        }
        let kept = released_requests(&pool, order_id).await;
        if !abandoned {
            assert_eq!(
                kept[0]["observation"]["held_before"]["resolution_note"],
                hash
            );
        }
        let before = read_order(&f, &f.seller.token, order_id).await;
        let (status, body) = if abandoned {
            record_usdt_refund(&f, order_id, hash, 42).await
        } else {
            resolve_call(
                &f.app,
                &f.seller.token,
                order_id,
                Some(Uuid::new_v4()),
                &json!({ "outcome": "refunded", "external_refund_reference": hash }),
            )
            .await
        };
        assert_eq!(
            status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "abandoned {abandoned}: {body}"
        );
        let reason = if abandoned {
            "refund_transaction_already_recorded"
        } else {
            "invalid_refund_reference"
        };
        assert_eq!(body["error"]["reason"], reason, "{body}");
        assert_eq!(read_order(&f, &f.seller.token, order_id).await, before);
        let (status, body) = try_refund(&f, &active).await;
        assert_eq!(status, StatusCode::OK, "fresh refund: {body}");
        assert_eq!(released_requests(&pool, order_id).await, kept);
    }
}

/// The same for another transfer. The first one stays what the seller decides on.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn another_transfer_beside_an_unrefunded_one_is_held_for_an_operator(pool: PgPool) {
    for abandoned in [false, true] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let active = late_transfer_in_review(&f).await;
        let order_id = &active.order.order_id;
        if abandoned {
            resolve_review(&f, order_id, "abandoned").await;
        }
        let before = read_order(&f, &f.seller.token, order_id).await;
        report_second_transfer(&f, &active);
        for (poll, news) in [(2, 1), (3, 0)] {
            let case = format!("abandoned {abandoned}, poll {poll}");
            assert_eq!(poll_now(&f.app, at(poll)).await, news, "{case}");
            assert_eq!(
                with_operator(&pool, order_id).await,
                [second_transfer_for(&active)],
                "{case}"
            );
            let after = read_order(&f, &f.seller.token, order_id).await;
            assert_eq!(after, before, "{case}");
        }
        let (status, body) = try_refund(&f, &active).await;
        assert_eq!(status, StatusCode::OK, "abandoned {abandoned}: {body}");
        let refunded = read_order(&f, &f.seller.token, order_id).await;
        let hash = refunded["external_refund"]["transaction_id"]
            .as_str()
            .expect("seller refund");
        resolve_needs_review(
            &pool,
            listed_entry(&pool, uuid(order_id), active.invoice).await,
            ReviewOutcome::Refunded,
            &format!(" {} ", hash.to_ascii_uppercase()),
            "operator",
            at(4),
        )
        .await
        .expect_err("the seller's refund did not return the second payment");
        assert_eq!(
            with_operator(&pool, order_id).await,
            [second_transfer_for(&active)]
        );
        operator_refunds(&pool, order_id).await;
        assert!(with_operator(&pool, order_id).await.is_empty());
        assert_eq!(read_order(&f, &f.seller.token, order_id).await, refunded);
    }
}

/// paykit-server names the address only without a doubt, so it can come after
/// the review has started, and go again.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_refund_address_follows_paykit_until_the_refund_is_recorded(pool: PgPool) {
    for abandoned in [false, true] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let active = active_order(&f).await;
        let order_id = &active.order.order_id;
        report_late_transfer(&f, &active, None);
        assert_eq!(poll_now(&f.app, at(1)).await, 1);
        if abandoned {
            resolve_review(&f, order_id, "abandoned").await;
        }
        for (poll, address) in [(2, Some(PAYMENT_ADDRESS)), (3, None)] {
            let before = facts(&pool, order_id).await.revision;
            report_late_transfer(&f, &active, address);
            assert_eq!(poll_now(&f.app, at(poll)).await, 1, "poll {poll}");
            let view = read_order(&f, &f.buyer.token, order_id).await;
            assert_eq!(view["payment_address"], json!(address), "poll {poll}");
            assert_eq!(facts(&pool, order_id).await.revision, before + 1);
        }
        assert_eq!(poll_now(&f.app, at(4)).await, 0, "nothing new");
        // The seller connected Paykit again, which now tries to credit it.
        let mut leg = usdt_leg(0, true, true, false);
        leg["tx_hash"] = json!(transfer_for(&active));
        f.paykit
            .set_marketplace_status(active.invoice, mismatched_usdt_status(&active, leg));
        assert_eq!(poll_now(&f.app, at(5)).await, 0, "still in its block");
        let stored = facts(&pool, order_id).await;
        assert_eq!(stored.payment_finality.as_deref(), Some("pending"));
        let (_, reason) = payment_and_reason(&pool, order_id).await;
        assert_eq!(reason.as_deref(), Some("late_settlement"));
    }
}

/// What was recorded stays, whatever paykit-server says about the transfer.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_recorded_refund_is_not_changed_by_a_later_report(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let first = late_transfer_in_review(&f).await;
    let order_id = &first.order.order_id;
    resolve_review(&f, order_id, "refunded").await;
    let before = read_order(&f, &f.buyer.token, order_id).await;
    assert_eq!(before["state"], json!("refunded_external"));

    report_paid_by_the_transfer_for(&f, &first, &active_order(&f).await);
    report_late_transfer(&f, &first, None);
    poll_now(&f.app, at(2)).await;
    poll_now(&f.app, at(3)).await;
    let after = read_order(&f, &f.buyer.token, order_id).await;
    for field in [
        "state",
        "external_refund",
        "refund_destination",
        "payment_address",
    ] {
        assert_eq!(after[field], before[field], "{field}");
    }
    assert_eq!(
        payment_and_reason(&pool, order_id).await,
        ("confirmed".into(), Some("late_settlement".into()))
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_matched_usdt_transfer_for_another_amount_than_offered_goes_to_review(pool: PgPool) {
    // paykit-server says matched, but the amount it reports is not the one
    // it offered for this request: the service never settles on that.
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    let mut leg = usdt_leg(1, true, true, false);
    leg["observed_amount"] = json!((TOTAL_USDT_UNITS + 10_000).to_string());
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(active.invoice, active.deadline, leg),
    );
    assert_eq!(poll_now(&f.app, at(1)).await, 1);
    let stored = facts(&pool, &order_id).await;
    assert_ne!(stored.state, "paid");
    let (state, _, _, _, reason) = payment_row(&pool, &order_id).await;
    assert_eq!(
        (state.as_str(), reason.as_deref()),
        ("manual_review", Some("amount_mismatch"))
    );
    assert_eq!(stored.payment_asset.as_deref(), Some("USDT"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn money_on_both_rails_goes_to_manual_review_and_is_never_refunded(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: Some(usdt_leg(1, true, true, false)),
                paid_asset: Some("BTC"),
            },
        ),
    );
    assert_eq!(poll_now(&f.app, at(1)).await, 1);
    let payment = payment_row(&pool, &order_id).await;
    assert_eq!(payment.0, "manual_review");
    assert_eq!(payment.4.as_deref(), Some("amount_mismatch"));
    let stored = facts(&pool, &order_id).await;
    assert_eq!(
        stored.state, "pending_payment",
        "nothing settles on its own"
    );
    assert_eq!(
        stored.payment_asset.as_deref(),
        Some("BTC"),
        "the rail Paykit names as paid first is the order's paid rail"
    );
    assert!(stored.paykit_second_rail_at.is_some());
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM receipts WHERE order_id = $1",
            &order_id
        )
        .await,
        0
    );
    let (external, observation): (Option<Value>, Option<Value>) =
        sqlx::query_as("SELECT external_refund, paykit_observation FROM orders WHERE id = $1")
            .bind(uuid(&order_id))
            .fetch_one(&pool)
            .await
            .expect("order row");
    assert!(external.is_none(), "never an automatic refund");
    let observation = observation.expect("both rails frozen");
    assert_eq!(observation["other_rail_asset"], json!("USDT"));
    assert_eq!(observation["other_rail_reference"], json!(TX_HASH));
    let seller_view = {
        let (status, body) = send(
            f.app.router.clone(),
            "GET",
            &format!("/v1/orders/{order_id}"),
            Some(&f.seller.token),
            &Value::Null,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        body
    };
    assert_eq!(
        seller_view["paykit_observation"]["other_rail_asset"],
        json!("USDT"),
        "the seller sees both rails"
    );
    let notices = delivered_notifications(&f.app, &f.seller.token, "bitcoin_manual_review").await;
    assert_eq!(notices.len(), 1, "the seller is told once: {notices:?}");
    assert_eq!(notices[0]["review_reason"], json!("amount_mismatch"));

    // A later poll leaves the review alone.
    assert_eq!(poll_now(&f.app, at(2)).await, 0);
    assert_eq!(payment_row(&pool, &order_id).await.0, "manual_review");

    // The seller resolves it through the existing path.
    let (status, body) = resolve_call(
        &f.app,
        &f.seller.token,
        &order_id,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "paid", "reason": "returned the extra payment from my wallet" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "resolve failed: {body}");
    assert_eq!(facts(&pool, &order_id).await.state, "paid");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_both_rails_order_resolved_paid_on_usdt_still_waits_for_finality(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    let both = |finalized: bool, confirmations: u32| {
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: Some(usdt_leg(confirmations, true, true, finalized)),
                paid_asset: Some("USDT"),
            },
        )
    };
    f.paykit
        .set_marketplace_status(active.invoice, both(false, 1));
    assert_eq!(poll_now(&f.app, at(1)).await, 1);
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.payment_asset.as_deref(), Some("USDT"));
    assert_eq!(stored.payment_finality.as_deref(), Some("pending"));
    assert_eq!(payment_row(&pool, &order_id).await.0, "manual_review");

    let (status, body) = resolve_call(
        &f.app,
        &f.seller.token,
        &order_id,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "paid", "reason": "returned the Bitcoin payment" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "resolve failed: {body}");
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.state, "paid");
    let (status, body) = execute(
        &f.app,
        &f.seller.token,
        &ship(&order_id, stored.revision, 21),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("payment_not_final"));

    // The paid order keeps polling for finality although a second rail was
    // already recorded.
    f.paykit
        .set_marketplace_status(active.invoice, both(true, 400));
    assert_eq!(poll_now(&f.app, at(2)).await, 1);
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.payment_finality.as_deref(), Some("final"));
    let (status, body) = execute(
        &f.app,
        &f.seller.token,
        &ship(&order_id, stored.revision, 22),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "ship once final: {body}");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn money_on_the_other_rail_after_settlement_is_held_for_an_operator_once(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    assert_eq!(facts(&pool, &order_id).await.state, "paid");

    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(2, true)),
                usdt: Some(usdt_leg(5, true, true, false)),
                paid_asset: Some("USDT"),
            },
        ),
    );
    assert_eq!(poll_now(&f.app, at(2)).await, 1);
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.state, "paid", "the order is never un-paid");
    assert_eq!(stored.payment_asset.as_deref(), Some("USDT"));
    assert!(stored.paykit_second_rail_at.is_some());
    assert_eq!(payment_row(&pool, &order_id).await.0, "confirmed");
    let held: Vec<(String, Option<String>)> = sqlx::query_as(
        "SELECT state, review_reason FROM paykit_superseded_attempts WHERE order_id = $1",
    )
    .bind(uuid(&order_id))
    .fetch_all(&pool)
    .await
    .expect("held attempts");
    assert_eq!(
        held,
        vec![(
            "needs_review".to_string(),
            Some("payment_settled".to_string())
        )]
    );
    poll_now(&f.app, at(3)).await;
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM paykit_superseded_attempts WHERE order_id = $1",
            &order_id
        )
        .await,
        1,
        "flagged once"
    );
}

/// The order's request was released once and is its current one again. Whatever
/// became of the released one, money on the other rail reaches an operator.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn money_on_the_other_rail_is_held_whatever_became_of_the_request_before(pool: PgPool) {
    for before in ["watching", "closed_unpaid", "resolved"] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let active = active_order(&f).await;
        let order_id = &active.order.order_id;
        record_released_request(&pool, order_id, before).await;
        let leg = usdt_leg(1, true, true, false);
        f.paykit.set_marketplace_status(
            active.invoice,
            usdt_status(active.invoice, active.deadline, leg.clone()),
        );
        poll_now(&f.app, at(1)).await;
        assert_eq!(facts(&pool, order_id).await.state, "paid", "{before}");
        assert_eq!(with_operator(&pool, order_id).await, [""; 0], "{before}");

        f.paykit
            .set_marketplace_status(active.invoice, bitcoin_beside(&active, Some(leg), "USDT"));
        poll_now(&f.app, at(2)).await;
        let mut held = vec![BTC_TXID];
        if before == "resolved" {
            held.push(BTC_TXID);
        }
        assert_eq!(with_operator(&pool, order_id).await, held, "{before}");
        assert!(facts(&pool, order_id).await.paykit_second_rail_at.is_some());
    }
}

/// Bitcoin that is in no block yet is not money on a second rail, whatever
/// became of its request: the order settles on its USDT transfer. The Bitcoin
/// is held for an operator once a block has it.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn bitcoin_in_no_block_is_no_second_rail_of_a_usdt_payment(pool: PgPool) {
    for request_state in ["proposed", "proposal_expired", "rejected"] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let active = active_order(&f).await;
        let order_id = active.order.order_id.clone();
        for (poll, bitcoin_confirmations) in [(1, 0), (2, 0), (3, 1)] {
            let mut report = status_body(
                active.invoice,
                active.deadline,
                StatusSpec {
                    payment_state: "confirmed",
                    bitcoin: Some(bitcoin_leg(bitcoin_confirmations, true)),
                    usdt: Some(usdt_leg(1, true, true, false)),
                    paid_asset: Some("USDT"),
                },
            );
            report["request_state"] = json!(request_state);
            f.paykit.set_marketplace_status(active.invoice, report);
            poll_now(&f.app, at(poll)).await;
            let stored = facts(&pool, &order_id).await;
            assert_eq!(stored.state, "paid", "{request_state}, poll {poll}");
            assert_eq!(stored.payment_asset.as_deref(), Some("USDT"));
            assert_eq!(
                stored.paykit_second_rail_at.is_some(),
                bitcoin_confirmations > 0,
                "{request_state}, poll {poll}"
            );
        }
    }
}

/// The block of a second payment can come days after the order was paid in USDT.
/// An operator still gets the Bitcoin, whether the seller or the service confirms.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn bitcoin_beside_a_usdt_payment_reaches_an_operator_whenever_its_block_comes(pool: PgPool) {
    for confirmation in [PaymentConfirmation::Automatic, PaymentConfirmation::Seller] {
        let f = fixture_confirmed_by(pool.clone(), Setup::both(), confirmation).await;
        for (request_state, on_time) in
            [("accepted", true), ("accepted", false), ("rejected", true)]
        {
            let case = format!("{confirmation:?}, {request_state}, on time {on_time}");
            let active = active_order(&f).await;
            let order_id = &active.order.order_id;
            let report = |bitcoin_confirmations| {
                let mut report = status_body(
                    active.invoice,
                    active.deadline,
                    StatusSpec {
                        payment_state: "confirmed",
                        bitcoin: Some(bitcoin_leg(bitcoin_confirmations, true)),
                        usdt: Some(usdt_leg(1, true, true, true)),
                        paid_asset: Some("USDT"),
                    },
                );
                report["request_state"] = json!(request_state);
                report["bitcoin"]["paid_on_time"] = json!(on_time);
                report
            };
            f.paykit.set_marketplace_status(active.invoice, report(0));
            poll_now(&f.app, at(1)).await;
            if confirmation == PaymentConfirmation::Seller {
                let (status, body) = confirm(&f, &f.seller.token, order_id).await;
                assert_eq!(status, StatusCode::OK, "{case}: {body}");
            }
            let paid = facts(&pool, order_id).await;
            assert_eq!(paid.state, "paid", "{case}");
            assert_eq!(paid.payment_asset.as_deref(), Some("USDT"), "{case}");
            assert_eq!(paid.payment_finality.as_deref(), Some("final"), "{case}");
            assert_eq!(held_attempts(&pool, order_id).await, [], "{case}");

            f.paykit.set_marketplace_status(active.invoice, report(1));
            poll_now(&f.app, active.deadline + Duration::days(3)).await;
            assert_eq!(with_operator(&pool, order_id).await, [BTC_TXID], "{case}");
            assert_eq!(facts(&pool, order_id).await.state, "paid", "{case}");
        }
    }
}

/// A seller can confirm USDT more than a day after the deadline. An operator
/// still gets the Bitcoin that Paykit saw beside it while the seller decided:
/// from its block on, first seen in a block, or missing from a later report.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn bitcoin_seen_while_the_seller_decides_reaches_an_operator(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    let mut ends = vec![];
    for (first, meanwhile) in [(Some(0), Some(1)), (None, Some(1)), (Some(0), None)] {
        let active = active_order(&f).await;
        let order_id = &active.order.order_id;
        let report = |bitcoin_confirmations: Option<u32>| {
            status_body(
                active.invoice,
                active.deadline,
                StatusSpec {
                    payment_state: "confirmed",
                    bitcoin: bitcoin_confirmations.map(|count| bitcoin_leg(count, true)),
                    usdt: Some(usdt_leg(1, true, true, true)),
                    paid_asset: Some("USDT"),
                },
            )
        };
        let entered = active.deadline + Duration::minutes(1);
        for (reported, polled_at) in [(first, entered), (meanwhile, entered + Duration::hours(12))]
        {
            f.paykit
                .set_marketplace_status(active.invoice, report(reported));
            poll_now(&f.app, polled_at).await;
        }
        assert_eq!(held_attempts(&pool, order_id).await, []);
        let (status, body) = confirm(&f, &f.seller.token, order_id).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let paid = facts(&pool, order_id).await;
        assert_eq!(paid.state, "paid");
        assert_eq!(paid.payment_asset.as_deref(), Some("USDT"));

        f.paykit
            .set_marketplace_status(active.invoice, report(Some(2)));
        poll_now(&f.app, entered + Duration::hours(24)).await;
        ends.push(with_operator(&pool, order_id).await);
    }
    assert_eq!(ends, [[BTC_TXID]; 3]);
}

/// The order a Bitcoin payment is reported for.
#[derive(Clone, Copy, Debug)]
enum ReportedFor {
    Open,
    /// It ended unpaid, and its item is free again.
    Expired,
    CancelledByBuyer,
}

/// Reports a Bitcoin payment of the right amount for a new order, with a USDT
/// transfer on time beside it if `usdt`. Returns the order's state, its
/// payment's state and why that is in review.
async fn report_bitcoin(
    f: &Fixture,
    order: ReportedFor,
    request_state: &str,
    on_time: bool,
    confirmations: u32,
    usdt: bool,
) -> (String, String, Option<String>) {
    let active = active_order(f).await;
    let order_id = &active.order.order_id;
    let deadline = active.deadline;
    let reported_at = match order {
        ReportedFor::Open if on_time => at(1),
        ReportedFor::Open => deadline + Duration::seconds(1),
        ReportedFor::Expired => {
            let expired = expire_due_payment_windows(&f.app.state, deadline + Duration::hours(1));
            expired.await.expect("expiry runs");
            assert_eq!(facts(&f.app.pool, order_id).await.state, "cancelled");
            deadline + Duration::hours(2)
        }
        ReportedFor::CancelledByBuyer => {
            cancel_order(f, &active).await;
            if on_time {
                at(1)
            } else {
                deadline + Duration::hours(1)
            }
        }
    };
    let mut bitcoin = bitcoin_leg(confirmations, true);
    bitcoin["paid_on_time"] = json!(on_time);
    let mut transfer = usdt_leg(1, true, true, false);
    transfer["tx_hash"] = json!(transfer_for(&active));
    let (payment_state, paid_asset) = match (usdt, on_time, confirmations) {
        (true, _, _) => ("confirmed", Some("USDT")),
        (_, false, _) => ("expired", None),
        (_, _, 0) => ("detected", Some("BTC")),
        _ => ("confirmed", Some("BTC")),
    };
    let mut report = status_body(
        active.invoice,
        deadline,
        StatusSpec {
            payment_state,
            bitcoin: Some(bitcoin),
            usdt: usdt.then_some(transfer),
            paid_asset,
        },
    );
    report["request_state"] = json!(request_state);
    f.paykit.set_marketplace_status(active.invoice, report);
    poll_now(&f.app, reported_at).await;
    let (payment, reason) = payment_and_reason(&f.app.pool, order_id).await;
    (facts(&f.app.pool, order_id).await.state, payment, reason)
}

/// What a Bitcoin payment does to its order: nothing before its first block,
/// however late it is and whatever became of its request.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn when_a_bitcoin_payment_counts_for_its_order(pool: PgPool) {
    use ReportedFor::{CancelledByBuyer, Expired, Open};
    let paid = ("paid", "confirmed", None);
    let waits = ("pending_payment", "awaiting_entitlement", None);
    let late = ("pending_payment", "manual_review", Some("late_settlement"));
    let both_rails = ("pending_payment", "manual_review", Some("amount_mismatch"));
    let still_ended = ("cancelled", "expired", None);
    let both_rails_ended = ("cancelled", "manual_review", Some("amount_mismatch"));
    for (order, request_state, on_time, confirmations, usdt, expected) in [
        (Open, "accepted", true, 0, false, waits),
        (Open, "accepted", true, 1, false, paid),
        (Open, "proposal_expired", true, 0, false, waits),
        (Open, "rejected", true, 0, false, waits),
        (Open, "rejected", true, 1, false, paid),
        (Open, "canceled", true, 1, false, paid),
        (Open, "rejected", false, 1, false, late),
        (Open, "accepted", false, 0, false, waits),
        (Open, "accepted", false, 1, false, late),
        (Open, "proposal_expired", false, 0, false, waits),
        (Open, "proposal_expired", false, 1, false, late),
        (Open, "proposed", false, 0, false, waits),
        (Open, "proposed", false, 1, false, late),
        (Expired, "accepted", true, 0, false, still_ended),
        (Expired, "accepted", true, 1, false, paid),
        (Expired, "accepted", false, 0, false, still_ended),
        (Expired, "accepted", false, 1, false, paid),
        (Expired, "rejected", false, 0, false, still_ended),
        (Expired, "rejected", false, 1, false, paid),
        (Expired, "proposed", false, 0, false, still_ended),
        (Expired, "proposed", false, 1, false, paid),
        (CancelledByBuyer, "canceled", true, 0, false, still_ended),
        (CancelledByBuyer, "canceled", true, 1, false, paid),
        // USDT beside it.
        (Open, "accepted", true, 0, true, paid),
        (Open, "accepted", true, 1, true, both_rails),
        (Open, "rejected", true, 0, true, paid),
        (Open, "rejected", true, 1, true, both_rails),
        (Open, "canceled", true, 1, true, both_rails),
        (Expired, "accepted", false, 0, true, paid),
        (Expired, "rejected", false, 0, true, paid),
        (Expired, "rejected", false, 1, true, both_rails_ended),
        (CancelledByBuyer, "canceled", true, 0, true, paid),
    ] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let (state, payment, reason) =
            report_bitcoin(&f, order, request_state, on_time, confirmations, usdt).await;
        assert_eq!(
            (state.as_str(), payment.as_str(), reason.as_deref()),
            expected,
            "{order:?}, {request_state}, on time {on_time}, {confirmations} confirmations, \
             USDT {usdt}"
        );
    }
}

/// The buyer can decline a request in their wallet. Their cancel of the order
/// cancels it too, as does the seller who changes the account payments go to.
/// None of it changes what a payment does.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_payment_on_a_declined_request_counts_like_one_on_an_accepted(pool: PgPool) {
    use ReportedFor::{CancelledByBuyer, Open};
    for confirmation in [PaymentConfirmation::Automatic, PaymentConfirmation::Seller] {
        for (on_time, confirmations, usdt) in [
            (true, 0, false),
            (true, 1, false),
            (false, 0, false),
            (true, 0, true),
            (true, 1, true),
            (false, 0, true),
        ] {
            let report = async |order, request_state| {
                let f = fixture_confirmed_by(pool.clone(), Setup::both(), confirmation).await;
                report_bitcoin(&f, order, request_state, on_time, confirmations, usdt).await
            };
            for (order, request_state) in [
                (Open, "rejected"),
                (Open, "canceled"),
                (CancelledByBuyer, "canceled"),
            ] {
                assert_eq!(
                    report(order, request_state).await,
                    report(order, "accepted").await,
                    "{order:?}, {request_state}, {confirmation:?}, on time {on_time}, \
                     {confirmations} confirmations, USDT {usdt}"
                );
            }
        }
    }
}

/// The buyer declines a request and pays it on time all the same. The payment
/// pays the order once, with its first block. USDT that comes beside it goes to
/// an operator.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_payment_on_time_on_a_declined_request_pays_the_order_once(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = &active.order.order_id;
    let receipts = "SELECT COUNT(*) FROM receipts WHERE order_id = $1";
    for (poll, confirmations, usdt) in [(1, 0, false), (2, 1, false), (3, 1, false), (4, 3, true)] {
        let mut report = status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: if confirmations == 0 {
                    "detected"
                } else {
                    "confirmed"
                },
                bitcoin: Some(bitcoin_leg(confirmations, true)),
                usdt: usdt.then(|| usdt_leg(1, true, true, false)),
                paid_asset: Some("BTC"),
            },
        );
        report["request_state"] = json!("rejected");
        f.paykit.set_marketplace_status(active.invoice, report);
        poll_now(&f.app, at(poll)).await;

        let paid = i64::from(confirmations > 0);
        let stored = facts(&pool, order_id).await;
        assert_eq!(
            (stored.state.as_str(), stored.payment_asset.as_deref()),
            [("pending_payment", None), ("paid", Some("BTC"))][usize::from(confirmations > 0)],
            "poll {poll}"
        );
        assert_eq!(count(&pool, receipts, order_id).await, paid, "poll {poll}");
        assert_eq!(payment_confirmed_events(&pool, order_id).await, paid);
        let operators = held_attempts(&pool, order_id).await;
        assert_eq!(operators.len(), usize::from(usdt), "poll {poll}");
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn usdt_after_a_bitcoin_settlement_is_held_for_an_operator(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: None,
                paid_asset: Some("BTC"),
            },
        ),
    );
    poll_now(&f.app, at(1)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_asset.as_deref(),
        Some("BTC")
    );
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(4, true)),
                usdt: Some(usdt_leg(1, true, true, false)),
                paid_asset: Some("BTC"),
            },
        ),
    );
    poll_now(&f.app, at(2)).await;
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.state, "paid");
    assert_eq!(stored.payment_asset.as_deref(), Some("BTC"));
    assert!(stored.paykit_second_rail_at.is_some());
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM paykit_superseded_attempts \
             WHERE order_id = $1 AND state = 'needs_review'",
            &order_id
        )
        .await,
        1
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_usdt_refund_follows_the_paid_rail_and_a_bitcoin_refund_does_not(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    let revision = facts(&pool, &order_id).await.revision;
    let address = "0xd8da6bf26964af9d7eed9e03e53415d37aa96045";
    let (status, body) = execute(
        &f.app,
        &f.buyer.token,
        &order_command(
            "refund.confirm_destination",
            &order_id,
            revision,
            json!({ "address": address }),
            5,
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "USDT order takes an address: {body}"
    );
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(view["refund_destination"]["address"], json!(address));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_bitcoin_order_has_no_refund_address_to_confirm(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: None,
                paid_asset: Some("BTC"),
            },
        ),
    );
    poll_now(&f.app, at(1)).await;
    let revision = facts(&pool, &order_id).await.revision;
    let (status, body) = execute(
        &f.app,
        &f.buyer.token,
        &order_command(
            "refund.confirm_destination",
            &order_id,
            revision,
            json!({ "address": "0xd8da6bf26964af9d7eed9e03e53415d37aa96045" }),
            6,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn usdt_on_a_released_attempt_is_held_for_review_not_routed(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let order = checkout_usd(&f).await;
    let order_id = order.order_id.clone();
    let (status, body) = bind(&f, &order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let first = facts(&pool, &order_id).await;
    let invoice = first.paykit_invoice_id.expect("invoice");
    // Paykit finalized the invoice before the activation arrived: the
    // marketplace releases the attempt.
    f.paykit.fail_commands_with(409, "invoice_finalized");
    drain(&f).await;
    f.paykit.clear_command_failure();
    assert_eq!(facts(&pool, &order_id).await.payment_method, None);
    let deadline = Utc::now() + Duration::minutes(30);
    let status = StatusSpec {
        payment_state: "confirmed",
        bitcoin: None,
        usdt: Some(not_credited_leg("request_ended", true)),
        paid_asset: None,
    };
    f.paykit
        .set_marketplace_status(invoice, status_body(invoice, deadline, status));
    // While the transfer counts for another order there is nothing to hold.
    let other = active_order(&f).await;
    f.paykit.set_marketplace_status(
        other.invoice,
        usdt_status(
            other.invoice,
            other.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    // One pass polls the orders first and the released attempts after them.
    poll_now(&f.app, at(1)).await;
    assert_eq!(facts(&pool, &other.order.order_id).await.state, "paid");
    assert_eq!(
        held_attempts(&pool, &order_id).await,
        vec![("watching".to_string(), None)]
    );
    sqlx::query("UPDATE orders SET paykit_observation = NULL WHERE id = $1")
        .bind(uuid(&other.order.order_id))
        .execute(&pool)
        .await
        .expect("another transfer");
    let client = f
        .app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref())
        .expect("client");
    marketplace_service::paykit_attempts::verify_due_released_attempts(
        &f.app.state,
        client,
        at(20),
    )
    .await
    .expect("released attempts poll");
    assert_eq!(
        held_attempts(&pool, &order_id).await,
        vec![("needs_review".to_string(), Some("other_rail".to_string()))]
    );
    assert_eq!(
        payment_row(&pool, &order_id).await.0,
        "awaiting_entitlement"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_pickup_order_paid_in_usdt_waits_for_finality_before_handover(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    // The same guard covers the pickup commands; the order is flipped to a
    // pickup order directly so the fixture needs no pickup listing.
    sqlx::query("UPDATE orders SET fulfillment = 'pickup' WHERE id = $1")
        .bind(uuid(&order_id))
        .execute(&pool)
        .await
        .expect("pickup order");
    for (kind, actor, number) in [
        ("fulfillment.mark_ready", &f.seller, 11_u64),
        ("fulfillment.confirm_pickup", &f.seller, 12),
        ("fulfillment.confirm_pickup", &f.buyer, 13),
    ] {
        let revision = facts(&pool, &order_id).await.revision;
        let (status, body) = execute(
            &f.app,
            &actor.token,
            &order_command(kind, &order_id, revision, json!({}), number),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{kind}: {body}");
        assert_eq!(
            body["error"]["reason"],
            json!("payment_not_final"),
            "{kind}"
        );
    }
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(90, true, true, true),
        ),
    );
    poll_now(&f.app, at(2)).await;
    let revision = facts(&pool, &order_id).await.revision;
    let (status, body) = execute(
        &f.app,
        &f.seller.token,
        &order_command("fulfillment.mark_ready", &order_id, revision, json!({}), 14),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "ready once final: {body}");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_usdt_payment_in_review_is_refunded_to_the_buyers_arbitrum_address(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(usdt_leg(1, false, true, false)),
                paid_asset: None,
            },
        ),
    );
    poll_now(&f.app, at(1)).await;
    let (state, _, _, _, reason) = payment_row(&pool, &order_id).await;
    assert_eq!(
        (state.as_str(), reason.as_deref()),
        ("manual_review", Some("amount_mismatch"))
    );

    let reference = format!("0x{}", "ab12".repeat(16));
    let (status, body) = resolve_call(
        &f.app,
        &f.seller.token,
        &order_id,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "refunded", "external_refund_reference": reference }),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "no address confirmed yet: {body}"
    );
    assert_eq!(
        body["error"]["reason"],
        json!("refund_destination_required")
    );

    let address = "0xd8da6bf26964af9d7eed9e03e53415d37aa96045";
    let revision = facts(&pool, &order_id).await.revision;
    let (status, body) = execute(
        &f.app,
        &f.buyer.token,
        &order_command(
            "refund.confirm_destination",
            &order_id,
            revision,
            json!({ "address": address }),
            15,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "address confirmed: {body}");
    let (status, body) = resolve_call(
        &f.app,
        &f.seller.token,
        &order_id,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "refunded", "external_refund_reference": reference }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "refund recorded: {body}");
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(view["state"], json!("refunded_external"));
    assert_eq!(
        view["external_refund"]["destination_address"],
        json!(address)
    );
    assert_eq!(view["external_refund"]["transaction_id"], json!(reference));
    assert_eq!(
        view["external_refund"]["amount_minor"],
        json!(UNDERPAID_CENTS),
        "the refund is what the buyer sent"
    );
}

/// An upstream `paykit` order whose USDT transfer did not match the amount:
/// the payment waits in review on the USDT rail (`payment_asset = 'USDT'`).
async fn upstream_usdt_review(f: &Fixture) -> (String, DateTime<Utc>) {
    let active = active_order(f).await;
    let order_id = active.order.order_id.clone();
    let mut leg = usdt_leg(1, false, true, false);
    leg["tx_hash"] = json!(transfer_for(&active));
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: None,
                usdt: Some(leg),
                paid_asset: None,
            },
        ),
    );
    poll_now(&f.app, at(1)).await;
    let (method, asset, entered_at): (Option<String>, Option<String>, Option<DateTime<Utc>>) =
        sqlx::query_as(
            "SELECT o.payment_method, o.payment_asset, p.manual_review_entered_at \
             FROM orders o JOIN payments p ON p.order_id = o.id WHERE o.id = $1",
        )
        .bind(uuid(&order_id))
        .fetch_one(&f.app.pool)
        .await
        .expect("review facts");
    assert_eq!(
        (method.as_deref(), asset.as_deref()),
        (Some("paykit"), Some("USDT"))
    );
    (order_id, entered_at.expect("in review"))
}

async fn confirm_refund_address(f: &Fixture, order_id: &str, number: u64) -> (StatusCode, Value) {
    let revision = facts(&f.app.pool, order_id).await.revision;
    execute(
        &f.app,
        &f.buyer.token,
        &order_command(
            "refund.confirm_destination",
            order_id,
            revision,
            json!({ "address": "0xd8da6bf26964af9d7eed9e03e53415d37aa96045" }),
            number,
        ),
    )
    .await
}

async fn record_usdt_refund(
    f: &Fixture,
    order_id: &str,
    transaction_id: &str,
    number: u64,
) -> (StatusCode, Value) {
    let revision = facts(&f.app.pool, order_id).await.revision;
    execute(
        &f.app,
        &f.seller.token,
        &order_command(
            "refund.record_external",
            order_id,
            revision,
            json!({ "amount_minor": UNDERPAID_CENTS, "transaction_id": transaction_id }),
            number,
        ),
    )
    .await
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_usdt_review_the_seller_ignores_is_reaped_and_its_refund_stays_open(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let (order_id, entered_at) = upstream_usdt_review(&f).await;

    let (alerts, abandoned) = watch_manual_reviews(
        &f.app.state,
        entered_at + Duration::days(MANUAL_REVIEW_INACTIVITY_DAYS),
    )
    .await
    .expect("watch runs");
    assert_eq!((alerts, abandoned), (1, 1));
    let (state, _, _, _, _) = payment_row(&pool, &order_id).await;
    assert_eq!(state, "expired");
    assert_eq!(facts(&pool, &order_id).await.state, "cancelled");

    // The money was received: the buyer can still give a refund address and
    // the seller can still record the refund to it.
    let (status, body) = confirm_refund_address(&f, &order_id, 31).await;
    assert_eq!(status, StatusCode::OK, "address after abandonment: {body}");
    let (status, body) = record_usdt_refund(&f, &order_id, TX_HASH, 32).await;
    assert_eq!(status, StatusCode::OK, "refund after abandonment: {body}");
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(view["state"], json!("refunded_external"));
    assert_eq!(
        view["external_refund"]["destination_address"],
        json!("0xd8da6bf26964af9d7eed9e03e53415d37aa96045")
    );
}

/// The seven-day reaper and the buyer's refund address, in both orders,
/// forced: a test transaction holds the order row, the first contender is
/// seen blocked on it, then the second, and only then is the row released,
/// so the first one queued goes first.
///
/// Reaper first: the buyer's command carries the revision it read before the
/// abandonment, so it is refused as stale, and the retry a client makes then
/// meets an abandoned payment and must still be accepted. Buyer first: the
/// address lands while the review is open and the reaper abandons after it.
/// Either way the seller can then record the refund.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn the_reaper_and_the_buyers_refund_address_race_and_the_refund_stays_open(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    for (round, reaper_first) in [(0u64, true), (1, false)] {
        let (order_id, entered_at) = upstream_usdt_review(&f).await;
        let at = entered_at + Duration::days(MANUAL_REVIEW_INACTIVITY_DAYS);
        let stale = order_command(
            "refund.confirm_destination",
            &order_id,
            facts(&pool, &order_id).await.revision,
            json!({ "address": "0xd8da6bf26964af9d7eed9e03e53415d37aa96045" }),
            40 + round * 4,
        );
        let (holder, holder_pid) = hold_order_row(&pool, uuid(&order_id)).await;
        let second_go = Notify::new();
        let reaper = async {
            if !reaper_first {
                second_go.notified().await;
            }
            watch_manual_reviews(&f.app.state, at)
                .await
                .expect("watch runs")
        };
        let buyer = async {
            if reaper_first {
                second_go.notified().await;
            }
            execute(&f.app, &f.buyer.token, &stale).await
        };
        let release = async {
            let first = wait_until_blocked_by(&pool, &[holder_pid], &[]).await;
            second_go.notify_one();
            wait_until_blocked_by(&pool, &[holder_pid, first], &[first]).await;
            holder.commit().await.expect("release the order row");
        };
        let ((alerts, abandoned), (status, body), ()) = tokio::join!(reaper, buyer, release);
        assert_eq!((alerts, abandoned), (1, 1), "round {round}");
        assert_eq!(
            payment_row(&pool, &order_id).await.0,
            "expired",
            "round {round}"
        );
        if reaper_first {
            assert_eq!(
                status,
                StatusCode::CONFLICT,
                "the stale address command: {body}"
            );
            assert_eq!(body["error"]["code"], json!("REVISION_CONFLICT"), "{body}");
            let (status, body) = confirm_refund_address(&f, &order_id, 41 + round * 4).await;
            assert_eq!(
                status,
                StatusCode::OK,
                "the retry after abandonment: {body}"
            );
        } else {
            assert_eq!(
                status,
                StatusCode::OK,
                "the address before abandonment: {body}"
            );
        }
        let hash = format!("0x{:064x}", round + 1);
        let (status, body) = record_usdt_refund(&f, &order_id, &hash, 42 + round * 4).await;
        assert_eq!(status, StatusCode::OK, "round {round}: {body}");
    }
}

/// An order whose first request Paykit had ended before it was activated, so
/// the buyer paid again. Returns the first invoice too.
async fn active_order_after_a_released_request(f: &Fixture) -> (Uuid, Active) {
    let order = checkout_usd(f).await;
    let (status, body) = bind(f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let first = facts(&f.app.pool, &order.order_id)
        .await
        .paykit_invoice_id
        .expect("invoice");
    f.paykit.fail_commands_with(409, "invoice_finalized");
    drain(f).await;
    f.paykit.clear_command_failure();
    let released = facts(&f.app.pool, &order.order_id).await;
    assert_eq!(released.payment_method, None);
    let (status, body) = bind(f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "the buyer pays again: {body}");
    drain(f).await;
    let bound = facts(&f.app.pool, &order.order_id).await;
    let invoice = bound.paykit_invoice_id.expect("invoice");
    assert_ne!(first, invoice);
    let deadline = bound.paykit_expires_at.expect("deadline pinned");
    let active = Active {
        order,
        invoice,
        deadline,
    };
    (first, active)
}

/// The seller has decided about the transfer on the order. Paykit still shows it
/// on the request the order had before, where it is no other payment.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_transfer_the_seller_decided_on_is_not_held_again_on_the_request_before(pool: PgPool) {
    for outcome in ["paid", "refunded"] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let (released, active) = active_order_after_a_released_request(&f).await;
        let order_id = &active.order.order_id;
        report_late_transfer(&f, &active, Some(PAYMENT_ADDRESS));
        poll_now(&f.app, at(1)).await;
        let (status, body) = confirm_refund_address(&f, order_id, 41).await;
        assert_eq!(status, StatusCode::OK, "address: {body}");
        resolve_review(&f, order_id, outcome).await;

        let mut leg = not_credited_leg("request_ended", true);
        leg["tx_hash"] = json!(transfer_for(&active));
        let mut status = mismatched_usdt_status(&active, leg);
        status["invoice_id"] = json!(released);
        f.paykit.set_marketplace_status(released, status);
        poll_now(&f.app, at(20)).await;
        let held = held_attempts(&pool, order_id).await;
        assert_eq!(held, [("watching".into(), None)], "{outcome}");
    }
}

/// Reports a transfer on `released`, a request that the order of `active` has
/// left.
fn report_on_released(
    f: &Fixture,
    released: Uuid,
    active: &Active,
    transfer: String,
    mut leg: Value,
) {
    leg["tx_hash"] = json!(transfer);
    let status = if leg["amount_matched"] == json!(true) {
        usdt_status(released, active.deadline, leg)
    } else {
        let mut status = mismatched_usdt_status(active, leg);
        status["invoice_id"] = json!(released);
        status
    };
    f.paykit.set_marketplace_status(released, status);
}

/// An order that left its first request before the transfer came to it, so an
/// operator has the transfer. The order waits for a payment of its next request.
async fn transfer_with_an_operator(f: &Fixture, leg: Value, poll: i64) -> Active {
    let (released, active) = active_order_after_a_released_request(f).await;
    let nothing = nothing_observed(active.invoice, active.deadline);
    f.paykit.set_marketplace_status(active.invoice, nothing);
    report_on_released(f, released, &active, transfer_for(&active), leg);
    poll_now(&f.app, at(poll)).await;
    assert_eq!(
        held_attempts(&f.app.pool, &active.order.order_id).await,
        [("needs_review".into(), Some("other_rail".into()))]
    );
    active
}

/// Bitcoin and USDT both come on a request that its order has left. The
/// operator's entry names both, also if the Bitcoin has no block yet.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_operator_sees_both_payments_on_a_request_its_order_has_left(pool: PgPool) {
    for confirmations in [3, 0] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let (released, active) = active_order_after_a_released_request(&f).await;
        let order_id = &active.order.order_id;
        let spec = StatusSpec {
            payment_state: "confirmed",
            bitcoin: Some(bitcoin_leg(confirmations, true)),
            usdt: Some(usdt_leg(1, true, true, false)),
            paid_asset: Some(["USDT", "BTC"][usize::from(confirmations > 0)]),
        };
        let both = status_body(released, active.deadline, spec);
        f.paykit.set_marketplace_status(released, both);
        poll_now(&f.app, at(1)).await;
        assert_eq!(
            held_attempts(&pool, order_id).await,
            [("needs_review".into(), Some("other_rail".into()))]
        );
        let entry = &released_requests(&pool, order_id).await[0]["observation"];
        assert_eq!(entry["observation"]["txid"], json!(TX_HASH));
        assert_eq!(entry["bitcoin"]["txid"], json!(BTC_TXID));
        assert_eq!(entry["bitcoin"]["confirmations"], json!(confirmations));
    }
}

/// All that is kept of the order's released requests.
async fn released_requests(pool: &PgPool, order_id: &str) -> Vec<Value> {
    sqlx::query_scalar(
        "SELECT to_jsonb(h) FROM paykit_superseded_attempts h \
         WHERE order_id = $1 ORDER BY invoice_id",
    )
    .bind(uuid(order_id))
    .fetch_all(pool)
    .await
    .expect("released requests")
}

/// The operator records that what they have of the order was given back.
async fn operator_refunds(pool: &PgPool, order_id: &str) {
    operator_decides(pool, order_id, ReviewOutcome::Refunded).await;
}

async fn operator_decides(pool: &PgPool, order_id: &str, outcome: ReviewOutcome) {
    let invoice: Uuid = sqlx::query_scalar(
        "SELECT invoice_id FROM paykit_superseded_attempts \
         WHERE order_id = $1 AND state = 'needs_review'",
    )
    .bind(uuid(order_id))
    .fetch_one(pool)
    .await
    .expect("operator's entry");
    let resolved = resolve_needs_review(
        pool,
        listed_entry(pool, uuid(order_id), invoice).await,
        outcome,
        &new_refund_hash(),
        "operator",
        at(0),
    )
    .await
    .expect("resolution");
    assert!(resolved);
}

/// An operator has a transfer, or has given it back. Paykit knows of neither,
/// so it can still credit the transfer to the order's next request or to
/// another order. It pays none of them, and no other seller is asked about it.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_transfer_an_operator_has_pays_no_other_request(pool: PgPool) {
    for refunded in [false, true] {
        let case = format!("refunded {refunded}");
        let f = fixture(pool.clone(), Setup::both()).await;
        let leg = not_credited_leg("request_ended", true);
        let first = transfer_with_an_operator(&f, leg, 1).await;
        let order_id = &first.order.order_id;
        if refunded {
            operator_refunds(&pool, order_id).await;
        }
        let kept = released_requests(&pool, order_id).await;

        report_paid_by_the_transfer_for(&f, &first, &first);
        poll_now(&f.app, at(2)).await;
        assert_unpaid(&f, &first, "awaiting_entitlement", &case).await;
        assert_pays_no_second_order(&f, &first, 3, &case).await;

        let other = active_order(&f).await;
        report_transfer(&f, &first, &other, not_credited_leg("late", false));
        poll_now(&f.app, at(4)).await;
        assert_unpaid(&f, &other, "awaiting_entitlement", &case).await;
        assert_eq!(review_notices(&f).await, 0, "{case}");
        assert_eq!(released_requests(&pool, order_id).await, kept, "{case}");
    }
}

/// The same for a transfer that an operator got before another one of the
/// request, whether or not it was given back in between.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_transfer_an_operator_had_before_another_one_pays_no_other_order(pool: PgPool) {
    for refunded in [false, true] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let first = late_transfer_in_review(&f).await;
        let order_id = &first.order.order_id;
        let transfers = [second_transfer_for(&first), new_refund_hash()];
        for (transfer, poll) in transfers.iter().zip([2, 3]) {
            let mut leg = not_credited_leg("late", false);
            leg["tx_hash"] = json!(transfer);
            f.paykit
                .set_marketplace_status(first.invoice, mismatched_usdt_status(&first, leg));
            poll_now(&f.app, at(poll)).await;
            if refunded {
                operator_refunds(&pool, order_id).await;
            }
        }
        let kept = released_requests(&pool, order_id).await;
        let newest = &kept[0]["observation"];
        assert_eq!(newest["observation"]["txid"], json!(transfers[1]));
        let before = &newest["held_before"]["observation"]["observation"];
        assert_eq!(before["txid"], json!(transfers[0]));

        for (transfer, poll) in transfers.iter().zip([4, 5]) {
            let case = format!("refunded {refunded}, poll {poll}");
            let second = active_order(&f).await;
            report_paid_by(&f, transfer.clone(), &second);
            poll_now(&f.app, at(poll)).await;
            assert_unpaid(&f, &second, "awaiting_entitlement", &case).await;
        }
        assert_eq!(released_requests(&pool, order_id).await, kept);
    }
}

/// An operator gets a transfer that waits for the seller of another order. It is
/// given back once: the review on that order ends without a decision.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_transfer_an_operator_gets_ends_the_review_of_another_order(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let reviewed = late_transfer_in_review(&f).await;
    let (released, active) = active_order_after_a_released_request(&f).await;
    let leg = not_credited_leg("request_ended", true);
    report_on_released(&f, released, &active, transfer_for(&reviewed), leg);
    poll_now(&f.app, at(2)).await;
    assert_eq!(
        held_attempts(&pool, &active.order.order_id).await,
        [("needs_review".into(), Some("other_rail".into()))]
    );
    let order_id = &reviewed.order.order_id;
    for outcome in ["refunded", "paid"] {
        assert_refused(try_resolve_review(&f, order_id, outcome).await, outcome);
    }
    poll_now(&f.app, at(3)).await;
    assert_unpaid(&f, &reviewed, "awaiting_entitlement", "reviewed").await;
}

/// One transaction can carry a transfer that an operator has and one for another
/// order. They are told apart like the transfers of two orders.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_transfer_beside_one_an_operator_has_counts_for_its_order(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    // Paykit credits a transfer once, so these are two.
    let first = transfer_with_an_operator(&f, usdt_leg(1, true, true, false), 1).await;
    let second = active_order(&f).await;
    report_paid_by_the_transfer_for(&f, &first, &second);
    poll_now(&f.app, at(2)).await;
    assert_eq!(facts(&pool, &second.order.order_id).await.state, "paid");

    // It names the address of one that it didn't credit on one order only.
    let mut leg = not_credited_leg("late", false);
    leg["payment_address"] = json!(PAYMENT_ADDRESS);
    let first = transfer_with_an_operator(&f, leg.clone(), 3).await;
    let second = reviewed_order(&f, Some(&first), leg, 4).await;
    let (status, body) = try_refund(&f, &second).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // Another amount is another transfer.
    let first = transfer_with_an_operator(&f, usdt_leg(1, false, true, false), 5).await;
    let second = active_order(&f).await;
    report_paid_by_the_transfer_for(&f, &first, &second);
    poll_now(&f.app, at(6)).await;
    assert_eq!(facts(&pool, &second.order.order_id).await.state, "paid");
}

/// An order in review because Bitcoin and this transfer are both there.
async fn both_rails_in_review(f: &Fixture, mut leg: Value, paid_first: Option<&str>) -> Active {
    let active = active_order(f).await;
    leg["tx_hash"] = json!(transfer_for(&active));
    let mut status = bitcoin_beside(&active, Some(leg), "BTC");
    status["paid_asset"] = json!(paid_first);
    f.paykit.set_marketplace_status(active.invoice, status);
    poll_now(&f.app, at(1)).await;
    assert_eq!(
        payment_and_reason(&f.app.pool, &active.order.order_id).await,
        ("manual_review".into(), Some("amount_mismatch".into()))
    );
    active
}

/// Of a payment on each rail the seller gives one back, or both, and how they
/// close the review doesn't say which. So the transfer pays no other order,
/// before that and after it.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_transfer_reviewed_beside_bitcoin_pays_no_other_order(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    for (paid_first, outcome) in [(Some("BTC"), "paid"), (None, "abandoned")] {
        let leg = not_credited_leg("request_ended", true);
        let first = both_rails_in_review(&f, leg, paid_first).await;
        assert_pays_no_second_order(&f, &first, 2, "in review").await;
        resolve_review(&f, &first.order.order_id, outcome).await;
        assert_pays_no_second_order(&f, &first, 3, outcome).await;
    }

    // Another amount is another transfer.
    let leg = usdt_leg(1, false, true, false);
    let first = both_rails_in_review(&f, leg, Some("BTC")).await;
    let second = active_order(&f).await;
    report_paid_by_the_transfer_for(&f, &first, &second);
    poll_now(&f.app, at(2)).await;
    assert_eq!(facts(&pool, &second.order.order_id).await.state, "paid");
}

/// Paykit credits a transfer once, so an equal one that it credited to another
/// order is not the one beside Bitcoin. A review that doesn't say whether that
/// one was credited takes both for one, so that none is paid out twice.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn two_credited_transfers_are_two_only_if_the_review_kept_the_credit(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    for kept in [true, false] {
        let leg = usdt_leg(1, true, true, false);
        let first = both_rails_in_review(&f, leg, Some("BTC")).await;
        let order_id = &first.order.order_id;
        let view = read_order(&f, &f.seller.token, order_id).await;
        let shown = &view["paykit_observation"];
        assert_eq!(shown["other_rail_reference"], json!(transfer_for(&first)));
        assert!(shown.get("other_rail_credited").is_none(), "{shown}");
        if !kept {
            sqlx::query(
                "UPDATE orders SET paykit_observation = \
                 paykit_observation - 'other_rail_credited' WHERE id = $1",
            )
            .bind(uuid(order_id))
            .execute(&pool)
            .await
            .expect("an earlier review");
        }

        let second = active_order(&f).await;
        report_paid_by_the_transfer_for(&f, &first, &second);
        poll_now(&f.app, at(2)).await;
        if kept {
            assert_eq!(facts(&pool, &second.order.order_id).await.state, "paid");
        } else {
            assert_unpaid(&f, &second, "awaiting_entitlement", "no credit kept").await;
        }
    }
}

/// The buyer cancels an order whose activation had gone through, though its
/// answer was lost. Paykit doesn't take the request back yet, so for now the
/// order has left it.
async fn cancelled_with_a_live_request(f: &Fixture) -> Active {
    let order = checkout_usd(f).await;
    let (status, body) = bind(f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let invoice = facts(&f.app.pool, &order.order_id)
        .await
        .paykit_invoice_id
        .expect("invoice");
    f.paykit.set_invoice_state(invoice, "active");
    let deadline = f.paykit.invoice(invoice).expect("invoice").expires_at;
    let active = Active {
        order,
        invoice,
        deadline: deadline.parse().expect("deadline"),
    };
    f.paykit.set_cancel_failure(Some((503, "unavailable")));
    cancel_order(f, &active).await;
    assert_eq!(request_state(f, &active).await, None);
    let status = usdt_status(invoice, active.deadline, usdt_leg(1, true, true, false));
    f.paykit.set_marketplace_status(invoice, status);
    active
}

async fn request_state(f: &Fixture, active: &Active) -> Option<String> {
    facts(&f.app.pool, &active.order.order_id)
        .await
        .paykit_request_state
}

/// Paykit now answers the void of a request that is live after all.
async fn paykit_answers_the_void(f: &Fixture) {
    f.paykit.set_cancel_failure(None);
    f.app.clock.advance_seconds(200);
    drain(f).await;
}

/// An operator has the transfer of a cancelled order, or has given it back, when
/// the order's request turns out to be live. The transfer doesn't pay the order.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_transfer_an_operator_has_pays_no_order_that_was_cancelled(pool: PgPool) {
    for refunded in [false, true] {
        let case = format!("refunded {refunded}");
        let f = fixture(pool.clone(), Setup::both()).await;
        let active = cancelled_with_a_live_request(&f).await;
        let order_id = &active.order.order_id;
        poll_now(&f.app, at(1)).await;
        assert_eq!(
            held_attempts(&pool, order_id).await,
            [("needs_review".into(), Some("other_rail".into()))],
            "{case}"
        );
        if refunded {
            operator_refunds(&pool, order_id).await;
        }
        let kept = released_requests(&pool, order_id).await;

        paykit_answers_the_void(&f).await;
        poll_now(&f.app, at(2)).await;
        assert_eq!(facts(&pool, order_id).await.state, "cancelled", "{case}");
        assert_unpaid(&f, &active, "expired", &case).await;
        assert_eq!(request_state(&f, &active).await, None, "{case}");
        assert_eq!(released_requests(&pool, order_id).await, kept, "{case}");
    }
}

/// Paykit couldn't say what a cancelled order's request had received, and an
/// operator looked into it. If they gave money back, the order stays off the
/// request. If they found none, or still look, it comes back.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn money_given_back_after_an_unclear_answer_pays_no_order_that_was_cancelled(pool: PgPool) {
    let mut ends = vec![];
    for decision in [
        None,
        Some(ReviewOutcome::Dismissed),
        Some(ReviewOutcome::Refunded),
    ] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let active = cancelled_with_a_live_request(&f).await;
        let order_id = &active.order.order_id;
        f.paykit
            .fail_marketplace_status_with(503, "recovery_required");
        poll_now(&f.app, at(1)).await;
        assert_eq!(
            held_attempts(&pool, order_id).await,
            [("needs_review".into(), Some("upstream_inconsistent".into()))]
        );
        if let Some(outcome) = decision {
            operator_decides(&pool, order_id, outcome).await;
        }

        f.paykit.clear_marketplace_status_failure();
        paykit_answers_the_void(&f).await;
        poll_now(&f.app, at(2)).await;
        ends.push(facts(&pool, order_id).await.state);
    }
    assert_eq!(ends, ["paid", "paid", "cancelled"]);
}

/// The request turns out to be live while a report on it is on its way to the
/// operator, and the transfer pays the order first. Nobody gives it back.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_transfer_that_paid_its_order_meanwhile_is_not_held(pool: PgPool) {
    a_late_report_holds_nothing(pool, false).await;
}

/// The same with a report that doesn't say what the request received: no operator
/// looks for money that has paid the order.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_unclear_answer_about_an_order_paid_meanwhile_is_not_held(pool: PgPool) {
    a_late_report_holds_nothing(pool, true).await;
}

/// Fails a test whose polls wait for each other for ever.
async fn in_time<T>(polls: impl Future<Output = T>) -> T {
    tokio::time::timeout(std::time::Duration::from_secs(60), polls)
        .await
        .expect("the polls end")
}

/// Polls at `now`. What Paykit reports on `invoice` by then is applied only
/// after `meanwhile`.
async fn poll_slowly(
    f: &Fixture,
    invoice: Uuid,
    now: DateTime<Utc>,
    meanwhile: impl Future<Output = ()>,
) -> u64 {
    let payments = f.app.state.payments.clone().expect("payments runtime");
    let report = payments
        .paykit
        .as_ref()
        .expect("client")
        .marketplace_payment_status(&f.seller.pubky, invoice, None, true)
        .await;
    let source = SlowStatus {
        payments,
        slow: invoice,
        report: Mutex::new(Some(report)),
        asked: Arc::new(Notify::new()),
        answer: Arc::new(Notify::new()),
    };
    let meanwhile = async {
        source.asked.notified().await;
        meanwhile.await;
        source.answer.notify_one();
    };
    let poll = verify_due_paykit_payments(&f.app.state, &source, now);
    let (applied, ()) = in_time(Box::pin(async { tokio::join!(poll, meanwhile) })).await;
    applied.expect("the slow poll runs")
}

async fn a_late_report_holds_nothing(pool: PgPool, unclear: bool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = cancelled_with_a_live_request(&f).await;
    let order_id = &active.order.order_id;
    if unclear {
        f.paykit
            .fail_marketplace_status_with(503, "recovery_required");
    }
    let applied = poll_slowly(&f, active.invoice, at(1), async {
        f.paykit.clear_marketplace_status_failure();
        paykit_answers_the_void(&f).await;
        poll_now(&f.app, at(2)).await;
        assert_eq!(facts(&pool, order_id).await.state, "paid");
    })
    .await;
    assert_eq!(applied, 0);
    assert_eq!(
        held_attempts(&pool, order_id).await,
        [("watching".into(), None)]
    );
    assert_eq!(facts(&pool, order_id).await.state, "paid");
}

fn attempts_admin(pool: &PgPool, args: &[&str]) -> std::process::Output {
    std::process::Command::new(env!("CARGO_BIN_EXE_paykit-attempts-admin"))
        .args(args)
        .env("DATABASE_URL", test_database_url(pool))
        .env("PAYKIT_ADMIN_OPERATOR", "operator")
        .output()
        .expect("admin binary runs")
}

/// What the operator is shown of the entry on this request, and what recording a
/// refund there answers.
fn listed_then_refunded(pool: &PgPool, order_id: &str, invoice: Uuid) -> (Value, Value, String) {
    let list = attempts_admin(pool, &["list"]);
    assert!(list.status.success());
    let entry = String::from_utf8_lossy(&list.stdout)
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).expect("a JSON line"))
        .find(|entry| entry["invoice_id"] == json!(invoice))
        .expect("the entry");
    let invoice = invoice.to_string();
    let refund = new_refund_hash();
    let version = entry["version"].as_str().expect("its version");
    let answer = attempts_admin(
        pool,
        &["resolve", order_id, &invoice, version, "refunded", &refund],
    );
    let said = String::from_utf8_lossy(&answer.stderr);
    let answer = match (answer.status.success(), said.contains("warning: ")) {
        (true, true) => "warned",
        (true, false) => "recorded",
        (false, _) => "refused",
    };
    (
        entry["order_state"].clone(),
        entry["order_on_request"].clone(),
        answer.into(),
    )
}

/// Paykit couldn't say what a request had received, and then its order came back
/// to it. The operator sees that. Money on the request is the order's, so no
/// refund is recorded there, before the order is paid and after it.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_operator_records_no_refund_where_the_order_takes_the_money(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = cancelled_with_a_live_request(&f).await;
    let order_id = &active.order.order_id;
    f.paykit
        .fail_marketplace_status_with(503, "recovery_required");
    poll_now(&f.app, at(1)).await;
    f.paykit.clear_marketplace_status_failure();
    paykit_answers_the_void(&f).await;
    for state in ["cancelled", "paid"] {
        assert_eq!(
            listed_then_refunded(&pool, order_id, active.invoice),
            (json!(state), json!(true), "refused".into())
        );
        assert_eq!(
            held_attempts(&pool, order_id).await,
            [("needs_review".into(), Some("upstream_inconsistent".into()))]
        );
        poll_now(&f.app, at(2)).await;
    }
    operator_decides(&pool, order_id, ReviewOutcome::Dismissed).await;
}

/// The same if the seller closes the review of that money without a refund: it is
/// still the order's, so its refund is recorded there, where it counts.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_payment_the_seller_gave_up_is_refunded_on_its_order(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = cancelled_with_a_live_request(&f).await;
    let order_id = &active.order.order_id;
    f.paykit
        .fail_marketplace_status_with(503, "recovery_required");
    poll_now(&f.app, at(1)).await;
    f.paykit.clear_marketplace_status_failure();
    paykit_answers_the_void(&f).await;
    report_late_transfer(&f, &active, Some(PAYMENT_ADDRESS));
    poll_now(&f.app, at(2)).await;
    resolve_review(&f, order_id, "abandoned").await;
    assert_eq!(
        listed_then_refunded(&pool, order_id, active.invoice),
        (json!("cancelled"), json!(true), "refused".into())
    );
    let (status, body) = confirm_refund_address(&f, order_id, 41).await;
    assert_eq!(status, StatusCode::OK, "address: {body}");
    let (status, body) = try_refund(&f, &active).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_pays_no_second_order(&f, &active, 3, "refunded").await;
    operator_decides(&pool, order_id, ReviewOutcome::Dismissed).await;
}

/// Bitcoin comes on the request of a cancelled order that offered only USDT, and
/// an operator gives it back. The order stays off the request, so that money
/// never pays it, and the refund is recorded.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn bitcoin_that_an_order_never_offered_goes_back(pool: PgPool) {
    let usdt_only = Setup {
        receivable: &["USDT"],
        ..Setup::both()
    };
    let f = fixture(pool.clone(), usdt_only).await;
    let active = cancelled_with_a_live_request(&f).await;
    let order_id = &active.order.order_id;
    let bitcoin = bitcoin_beside(&active, None, "BTC");
    f.paykit.set_marketplace_status(active.invoice, bitcoin);
    poll_now(&f.app, at(1)).await;
    assert_eq!(
        held_attempts(&pool, order_id).await,
        [("needs_review".into(), Some("upstream_inconsistent".into()))]
    );

    paykit_answers_the_void(&f).await;
    poll_now(&f.app, at(2)).await;
    assert_eq!(request_state(&f, &active).await, None);
    assert_eq!(
        listed_then_refunded(&pool, order_id, active.invoice),
        (json!("cancelled"), json!(false), "recorded".into())
    );
}

/// Paykit saw a payment in no block on a request that its order had left, and
/// then the order came back to it. The order follows that payment itself, so no
/// operator is asked about it, before its block and after it.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn no_operator_is_asked_about_a_payment_the_order_follows(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = cancelled_with_a_live_request(&f).await;
    let order_id = &active.order.order_id;
    let report = |confirmations: u32| {
        let spec = StatusSpec {
            payment_state: ["detected", "confirmed"][usize::from(confirmations > 0)],
            bitcoin: Some(bitcoin_leg(confirmations, true)),
            usdt: None,
            paid_asset: Some("BTC"),
        };
        status_body(active.invoice, active.deadline, spec)
    };
    f.paykit.set_marketplace_status(active.invoice, report(0));
    poll_now(&f.app, at(1)).await;
    paykit_answers_the_void(&f).await;
    poll_now(&f.app, at(2)).await;
    for (days, confirmations, state) in [(8, 0, "cancelled"), (9, 1, "paid"), (10, 2, "paid")] {
        f.paykit
            .set_marketplace_status(active.invoice, report(confirmations));
        poll_now(&f.app, at(2) + Duration::days(days)).await;
        assert_eq!(facts(&pool, order_id).await.state, state, "day {days}");
        assert_eq!(
            held_attempts(&pool, order_id).await,
            [("watching".into(), None)],
            "day {days}"
        );
    }
}

/// An order can be paid and still have money that goes back: a second payment, or
/// one on a request it has left. Both refunds are recorded. If nothing says that
/// the order was paid with other money, the operator is warned.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_operator_records_a_refund_beside_the_payment_of_an_order(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let (released, active) = active_order_after_a_released_request(&f).await;
    let order_id = &active.order.order_id;
    let leg = usdt_leg(1, true, true, true);
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(active.invoice, active.deadline, leg.clone()),
    );
    poll_now(&f.app, at(1)).await;
    f.paykit
        .set_marketplace_status(active.invoice, bitcoin_beside(&active, Some(leg), "USDT"));
    poll_now(&f.app, at(2)).await;
    f.paykit
        .fail_marketplace_status_with(503, "recovery_required");
    poll_now(&f.app, at(20)).await;
    assert_eq!(
        listed_then_refunded(&pool, order_id, active.invoice),
        (json!("paid"), json!(true), "recorded".into())
    );
    assert_eq!(
        listed_then_refunded(&pool, order_id, released),
        (json!("paid"), json!(false), "warned".into())
    );
}

/// An order has left two requests, and a transfer shows up on each. Two are both
/// held for an operator. The same one is held once.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_transfer_on_two_released_requests_of_an_order_is_held_once(pool: PgPool) {
    for same in [false, true] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let (released, active) = active_order_after_a_released_request(&f).await;
        let order_id = &active.order.order_id;
        refuse(&f, &active, at(1)).await;
        assert_eq!(
            held_attempts(&pool, order_id).await,
            [("watching".into(), None), ("watching".into(), None)]
        );
        let other = if same {
            transfer_for(&active)
        } else {
            second_transfer_for(&active)
        };
        for (request, transfer) in [(released, transfer_for(&active)), (active.invoice, other)] {
            let leg = not_credited_leg("request_ended", true);
            report_on_released(&f, request, &active, transfer, leg);
        }
        for poll in [20, 40] {
            poll_now(&f.app, at(poll)).await;
            let mut held = held_attempts(&pool, order_id).await;
            held.sort();
            let with_operator = ("needs_review".to_string(), Some("other_rail".to_string()));
            let second = if same {
                ("watching".into(), None)
            } else {
                with_operator.clone()
            };
            assert_eq!(held, [with_operator, second], "same {same}, poll {poll}");
        }
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn bitcoin_on_a_released_paykit_attempt_takes_the_late_money_path(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let (first, active) = active_order_after_a_released_request(&f).await;
    let order_id = active.order.order_id;

    // The first attempt's request was in fact live: Bitcoin lands on it.
    let deadline = Utc::now() + Duration::minutes(30);
    f.paykit.set_marketplace_status(
        first,
        status_body(
            first,
            deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: None,
                paid_asset: Some("BTC"),
            },
        ),
    );
    let client = f
        .app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref())
        .expect("client");
    let routed = marketplace_service::paykit_attempts::verify_due_released_attempts(
        &f.app.state,
        client,
        at(1),
    )
    .await
    .expect("released attempts poll");
    assert_eq!(routed, 1, "the paid released attempt is routed");
    // Attempt 2 still holds the stock, so the late money takes the existing
    // late-money path: the paid attempt becomes the attempt of record and a
    // human decides.
    let (state, _, _, _, reason) = payment_row(&pool, &order_id).await;
    assert_eq!(
        (state.as_str(), reason.as_deref()),
        ("manual_review", Some("late_settlement"))
    );
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.paykit_invoice_id, Some(first));
    assert_eq!(stored.payment_method.as_deref(), Some("paykit"));
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(view["accepted_assets"], json!(["BTC"]));
    assert_eq!(view["payment_amounts"], json!({ "BTC": quoted_sats() }));
}

/// The buyer cancels the order, and the service asks Paykit to cancel its
/// request.
async fn cancel_order(f: &Fixture, active: &Active) {
    let order_id = &active.order.order_id;
    let view = read_order(f, &f.buyer.token, order_id).await;
    let command = order_command(
        "order.cancel_request",
        order_id,
        view["revision"].as_i64().expect("revision"),
        json!({ "reason": "Changed mind" }),
        (Uuid::new_v4().as_u128() % 1_000_000_000_000) as u64,
    );
    let (status, body) = execute(&f.app, &f.buyer.token, &command).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    drain(f).await;
}

/// The buyer pays and cancels before the service has seen it. paykit-server
/// has, so it doesn't withdraw the request, and the payment is still found.
/// Returns the order's state, the payment's state and its review reason.
async fn cancel_after_paykit_saw_the_payment(
    f: &Fixture,
    paid: StatusSpec,
) -> (String, String, Option<String>) {
    let pool = &f.app.pool;
    let active = active_order(f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_cancel_failure(Some((409, "payment_detected")));
    cancel_order(f, &active).await;
    let refused = f.paykit.calls().into_iter().filter(|call| {
        call.path == "/marketplace/payment-requests/cancel"
            && call.body["invoice_id"] == json!(active.invoice)
    });
    assert_eq!(refused.count(), 1);
    let open = "SELECT COUNT(*) FROM outbox WHERE kind = 'paykit.void' \
                AND delivered_at IS NULL AND (payload->>'order_id')::uuid = $1";
    assert_eq!(count(pool, open, &order_id).await, 0, "no second try");
    let stored = facts(pool, &order_id).await;
    assert_eq!(stored.state, "cancelled");
    assert_eq!(stored.paykit_request_state.as_deref(), Some("pending"));

    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(active.invoice, active.deadline, paid),
    );
    assert_eq!(poll_now(&f.app, at(1)).await, 1);
    let (payment, _, _, _, reason) = payment_row(pool, &order_id).await;
    (facts(pool, &order_id).await.state, payment, reason)
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_cancel_treats_usdt_paykit_already_saw_like_bitcoin(pool: PgPool) {
    for confirmation in [PaymentConfirmation::Automatic, PaymentConfirmation::Seller] {
        let f = fixture_confirmed_by(pool.clone(), Setup::both(), confirmation).await;
        let bitcoin = StatusSpec {
            payment_state: "confirmed",
            bitcoin: Some(bitcoin_leg(1, true)),
            usdt: None,
            paid_asset: Some("BTC"),
        };
        let bitcoin = cancel_after_paykit_saw_the_payment(&f, bitcoin).await;
        let f = fixture_confirmed_by(pool.clone(), Setup::both(), confirmation).await;
        let usdt = StatusSpec {
            payment_state: "confirmed",
            bitcoin: None,
            usdt: Some(usdt_leg(1, true, true, false)),
            paid_asset: Some("USDT"),
        };
        let usdt = cancel_after_paykit_saw_the_payment(&f, usdt).await;
        assert_eq!(usdt, bitcoin, "{confirmation:?}");
        if confirmation == PaymentConfirmation::Seller {
            let review = Some("late_settlement".to_string());
            assert_eq!(usdt, ("cancelled".into(), "manual_review".into(), review));
        }
    }
}

// ---------------------------------------------------------------------------
// A request refused before anything was paid
// ---------------------------------------------------------------------------

/// The buyer refuses the order's request in their wallet, and the poll at
/// `now` learns it. Returns what the poll applied.
async fn refuse(f: &Fixture, active: &Active, now: DateTime<Utc>) -> u64 {
    let mut status = nothing_observed(active.invoice, active.deadline);
    status["request_state"] = json!("rejected");
    f.paykit.set_marketplace_status(active.invoice, status);
    poll_now(&f.app, now).await
}

/// Binds the order through `paykit` again and activates the new request.
async fn bind_again(f: &Fixture, order: PendingOrder) -> Active {
    bind_replacement(f, order, "paykit").await
}

async fn bind_replacement(f: &Fixture, order: PendingOrder, method: &str) -> Active {
    let (status, body) = bind(f, &order.order_id, method).await;
    assert_eq!(status, StatusCode::OK, "the new request: {body}");
    drain(f).await;
    let stored = facts(&f.app.pool, &order.order_id).await;
    assert_eq!(stored.payment_method.as_deref(), Some(method));
    assert_eq!(stored.paykit_request_state.as_deref(), Some("pending"));
    Active {
        invoice: stored.paykit_invoice_id.expect("invoice pinned"),
        deadline: stored.paykit_expires_at.expect("deadline pinned"),
        order,
    }
}

/// The order's columns that describe one Paykit request and still have a value.
async fn request_columns(pool: &PgPool, order_id: &str) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT c.key FROM orders o, jsonb_each(to_jsonb(o)) c WHERE o.id = $1 \
         AND c.value <> 'null'::jsonb \
         AND (c.key LIKE 'paykit\\_%' OR c.key LIKE 'bitcoin\\_quote%' \
              OR c.key LIKE 'usd\\_conversion%') \
         AND c.key NOT IN ('paykit_bind_attempt', 'paykit_last_checked_at') ORDER BY c.key",
    )
    .bind(uuid(order_id))
    .fetch_all(pool)
    .await
    .expect("order columns")
}

/// The next payment starts from the listing's price: nothing of the released
/// request is left on the order or its payment, however it was released and
/// whatever it was priced in.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_released_request_leaves_the_order_at_its_listing_price(pool: PgPool) {
    let usdt_only = || Setup {
        receivable: &["USDT"],
        ..Setup::both()
    };
    let bitcoin_only = || Setup {
        multi_asset: false,
        usdt_flag: false,
        usdt_listed: false,
        ..Setup::both()
    };
    for (round, (setup, refused)) in [
        (Setup::both(), true),
        (Setup::both(), false),
        (usdt_only(), true),
        (bitcoin_only(), true),
    ]
    .into_iter()
    .enumerate()
    {
        let f = fixture(pool.clone(), setup).await;
        let order_id = if refused {
            let active = active_order(&f).await;
            assert_eq!(refuse(&f, &active, at(1)).await, 1, "round {round}");
            active.order.order_id
        } else {
            let order = checkout_usd(&f).await;
            let (status, body) = bind(&f, &order.order_id, "paykit").await;
            assert_eq!(status, StatusCode::OK, "round {round}: {body}");
            f.paykit.fail_commands_with(409, "invoice_finalized");
            drain(&f).await;
            f.paykit.clear_command_failure();
            order.order_id
        };
        assert_eq!(
            payment_row(&pool, &order_id).await,
            (
                "awaiting_entitlement".to_string(),
                TOTAL_CENTS as i64,
                "USD".to_string(),
                2,
                None
            ),
            "round {round}"
        );
        assert_eq!(
            request_columns(&pool, &order_id).await,
            ["paykit_activation_state"],
            "round {round}"
        );

        let total = bind_paypal_method(&f.app, &f.seller, &f.buyer, &order_id).await;
        assert_eq!(
            post_completed_ipn(&f.app, &order_id, &format!("TXN-REFUSED-{round}"), total).await,
            StatusCode::OK
        );
        let receipt: (i64, String, i32) = sqlx::query_as(
            "SELECT total_minor, currency, exponent FROM receipts WHERE order_id = $1",
        )
        .bind(uuid(&order_id))
        .fetch_one(&pool)
        .await
        .expect("the PayPal payment's receipt");
        assert_eq!(
            receipt,
            (TOTAL_CENTS as i64, "USD".to_string(), 2),
            "round {round}"
        );
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn locks_accepts_an_order_whose_request_was_refused(pool: PgPool) {
    let mut f = fixture(
        pool.clone(),
        Setup {
            usd_listing: false,
            ..Setup::both()
        },
    )
    .await;
    f.app.state = f
        .app
        .state
        .clone()
        .with_locks(Some(Arc::new(LocksRuntime {
            keys: test_locks_keys(),
            client: Arc::new(FakeLocksClient::default()),
        })))
        .with_homeserver(Some(test_locks_homeserver()));
    f.app.router = marketplace_service::http::build_router(f.app.state.clone());
    let order = create_pending_locks_order(&f.app, &f.seller, &f.buyer).await;
    let active = bind_again(&f, order).await;
    assert_eq!(refuse(&f, &active, at(1)).await, 1);

    let revision: i64 = sqlx::query_scalar("SELECT revision FROM payments WHERE order_id = $1")
        .bind(uuid(&active.order.order_id))
        .fetch_one(&pool)
        .await
        .expect("payment row");
    let mut command = prepare_locks_command(&active.order.payment_id, 1);
    command["expected_revision"] = json!(revision);
    let (status, body) = execute(&f.app, &f.buyer.token, &command).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

async fn hold_expires_at(pool: &PgPool, order_id: &str) -> Option<DateTime<Utc>> {
    sqlx::query_scalar("SELECT hold_expires_at FROM orders WHERE id = $1")
        .bind(uuid(order_id))
        .fetch_one(pool)
        .await
        .expect("order row")
}

/// Leaves `seconds` of the order's hold.
async fn shorten_hold(f: &Fixture, order_id: &str, seconds: i64) -> DateTime<Utc> {
    sqlx::query_scalar(
        "UPDATE orders SET hold_expires_at = $2 WHERE id = $1 RETURNING hold_expires_at",
    )
    .bind(uuid(order_id))
    .bind(f.app.clock.now() + Duration::seconds(seconds))
    .fetch_one(&f.app.pool)
    .await
    .expect("order row")
}

fn prepare_calls(paykit: &FakePaykit) -> usize {
    paykit
        .calls()
        .iter()
        .filter(|call| call.path == "/marketplace/payment-requests/prepare")
        .count()
}

/// paykit-server activates one invoice per payment reference of a seller
/// (`reference_in_use`), so every try of an order asks with its own: after an
/// activation it refused, a prepare that failed and a request the buyer
/// refused.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn every_try_of_an_order_has_its_own_payment_reference(pool: PgPool) {
    for method in ["paykit", "bitcoin"] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let order = checkout_usd(&f).await;
        let id = order.order_id.clone();
        f.paykit.fail_commands_with(409, "reference_in_use");
        let (status, body) = bind(&f, &id, method).await;
        assert_eq!(status, StatusCode::OK, "{method}: {body}");
        drain(&f).await;
        f.paykit.clear_command_failure();
        assert_eq!(facts(&pool, &id).await.payment_method, None, "{method}");

        f.paykit.fail_creation_with_status(503, "unavailable");
        let (status, body) = bind(&f, &id, method).await;
        assert_ne!(status, StatusCode::OK, "{method}: {body}");
        f.paykit.clear_creation_failure();

        let (status, body) = bind(&f, &id, method).await;
        assert_eq!(status, StatusCode::OK, "{method}: {body}");
        drain(&f).await;
        let stored = facts(&pool, &id).await;
        let active = Active {
            order,
            invoice: stored.paykit_invoice_id.expect("invoice pinned"),
            deadline: stored.paykit_expires_at.expect("deadline pinned"),
        };
        assert_eq!(refuse(&f, &active, at(1)).await, 1, "{method}");
        let (status, body) = bind(&f, &id, method).await;
        assert_eq!(status, StatusCode::OK, "{method}: {body}");

        let sent: Vec<Uuid> = f
            .paykit
            .calls()
            .iter()
            .filter(|call| call.path == "/marketplace/payment-requests/prepare")
            .map(|call| uuid(call.body["reference"].as_str().expect("a reference")))
            .collect();
        assert_eq!(sent.len(), 4, "{method}");
        let own: std::collections::HashSet<_> = sent.iter().collect();
        assert_eq!(own.len(), sent.len(), "{method}: {sent:?}");
        let stored: Option<Uuid> =
            sqlx::query_scalar("SELECT paykit_payment_reference FROM orders WHERE id = $1")
                .bind(uuid(&id))
                .fetch_one(&pool)
                .await
                .expect("order row");
        assert_eq!(stored.as_ref(), sent.last(), "{method}");
    }
}

/// Refusing and choosing again never holds the item longer than the first
/// request did.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn choosing_again_never_holds_the_item_past_the_first_deadline(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let mut active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    let first_deadline = active.deadline;
    let mut hold = hold_expires_at(&pool, &order_id).await.expect("a hold");
    for round in 1..=3 {
        assert_eq!(refuse(&f, &active, at(round)).await, 1, "round {round}");
        assert_eq!(hold_expires_at(&pool, &order_id).await, Some(hold));
        let (status, body) = bind(&f, &order_id, "paykit").await;
        assert_eq!(status, StatusCode::OK, "round {round}: {body}");
        assert_eq!(hold_expires_at(&pool, &order_id).await, Some(hold));
        drain(&f).await;
        let stored = facts(&pool, &order_id).await;
        assert_eq!(stored.paykit_request_state.as_deref(), Some("pending"));
        let deadline = stored.paykit_expires_at.expect("deadline");
        assert!(deadline <= first_deadline, "round {round}: {deadline}");
        let shortened = hold_expires_at(&pool, &order_id).await.expect("a hold");
        assert!(shortened <= hold, "round {round}: {shortened}");
        hold = shortened;
        active = Active {
            invoice: stored.paykit_invoice_id.expect("invoice"),
            deadline,
            order: active.order,
        };
    }

    // The hold also bounds a payment on another rail.
    assert_eq!(refuse(&f, &active, at(4)).await, 1);
    let left = shorten_hold(&f, &order_id, 600).await;
    bind_paypal_method(&f.app, &f.seller, &f.buyer, &order_id).await;
    assert_eq!(hold_expires_at(&pool, &order_id).await, Some(left));
}

/// A report of money on its way that neither pays the order nor keeps its item
/// past the hold of its request, and what Paykit says once it is gone.
#[derive(Debug, Clone, Copy)]
enum OnItsWay {
    ShortBitcoin,
    PendingUsdt,
    FullBitcoinThenGone,
    FullBitcoinThenShort,
}

const ON_ITS_WAY: [OnItsWay; 4] = [
    OnItsWay::ShortBitcoin,
    OnItsWay::PendingUsdt,
    OnItsWay::FullBitcoinThenGone,
    OnItsWay::FullBitcoinThenShort,
];

/// Reports the money and polls. Returns the order's hold afterwards. While the
/// full Bitcoin amount is seen, the item is kept for a day past the deadline.
async fn report_on_its_way(
    f: &Fixture,
    active: &Active,
    money: OnItsWay,
    first_poll: i64,
) -> Option<DateTime<Utc>> {
    let report = |bitcoin: Option<Value>, usdt: Option<Value>| {
        let spec = StatusSpec {
            payment_state: "detected",
            bitcoin,
            usdt,
            paid_asset: None,
        };
        let body = status_body(active.invoice, active.deadline, spec);
        f.paykit.set_marketplace_status(active.invoice, body);
    };
    let mut short = bitcoin_leg(0, false);
    short["observed_sats"] = json!(quoted_sats() - 1);
    // Paykit never calls a short payment paid on time.
    short["paid_on_time"] = json!(false);
    let mut polls = first_poll;
    match money {
        OnItsWay::ShortBitcoin => report(Some(short), None),
        OnItsWay::PendingUsdt => report(None, Some(usdt_leg(0, true, true, false))),
        OnItsWay::FullBitcoinThenGone | OnItsWay::FullBitcoinThenShort => {
            report(Some(bitcoin_leg(0, true)), None);
            poll_now(&f.app, at(polls)).await;
            assert_eq!(
                hold_expires_at(&f.app.pool, &active.order.order_id).await,
                Some(active.deadline + Duration::hours(24)),
                "{money:?} while seen"
            );
            polls += 1;
            if matches!(money, OnItsWay::FullBitcoinThenShort) {
                report(Some(short), None);
            } else {
                f.paykit.set_marketplace_status(
                    active.invoice,
                    nothing_observed(active.invoice, active.deadline),
                );
            }
        }
    }
    poll_now(&f.app, at(polls)).await;
    hold_expires_at(&f.app.pool, &active.order.order_id).await
}

/// Latest prepare expiry, payment window and skew margin of the order's request.
async fn full_bind_hold(pool: &PgPool, order_id: &str) -> DateTime<Utc> {
    sqlx::query_scalar(
        "SELECT paykit_prepare_expires_at \
         + make_interval(secs => paykit_payment_window_seconds + 60) FROM orders WHERE id = $1",
    )
    .bind(uuid(order_id))
    .fetch_one(pool)
    .await
    .expect("order row")
}

/// Money seen on a request chosen after a refusal doesn't keep the item past
/// the hold the order had when it was chosen.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn money_seen_after_a_refusal_keeps_the_first_hold_limit(pool: PgPool) {
    for money in ON_ITS_WAY {
        let f = fixture(pool.clone(), Setup::both()).await;
        let first = active_order(&f).await;
        let order_id = first.order.order_id.clone();
        assert_eq!(refuse(&f, &first, at(1)).await, 1);
        let limit = shorten_hold(&f, &order_id, 600).await;
        let second = bind_again(&f, first.order).await;
        assert!(full_bind_hold(&pool, &order_id).await > limit);

        let hold = report_on_its_way(&f, &second, money, 2)
            .await
            .expect("a hold");
        assert!(hold <= limit, "{money:?}: {hold} past {limit}");
        assert!(hold >= second.deadline, "{money:?}: {hold}");
    }
}

/// The same after two refusals: the limit is the hold kept from the second.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn money_seen_after_two_refusals_keeps_the_latest_hold_limit(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let first = active_order(&f).await;
    let order_id = first.order.order_id.clone();
    assert_eq!(refuse(&f, &first, at(1)).await, 1);
    let second = bind_again(&f, first.order).await;
    assert_eq!(refuse(&f, &second, at(2)).await, 1);
    let limit = hold_expires_at(&pool, &order_id).await.expect("a hold");
    let third = bind_again(&f, second.order).await;

    let hold = report_on_its_way(&f, &third, OnItsWay::ShortBitcoin, 3).await;
    let hold = hold.expect("a hold");
    assert!(hold <= limit, "{hold} past {limit}");
    assert!(hold >= third.deadline, "{hold}");
}

/// A first request keeps the item until its latest possible deadline.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn money_seen_on_a_first_request_keeps_its_bind_hold(pool: PgPool) {
    for money in ON_ITS_WAY {
        let f = fixture(pool.clone(), Setup::both()).await;
        let active = active_order(&f).await;
        let expected = full_bind_hold(&pool, &active.order.order_id).await;
        let hold = report_on_its_way(&f, &active, money, 1).await;
        assert_eq!(hold, Some(expected), "{money:?}");
    }
}

/// A hold that an older service left from another request isn't this one's,
/// whether it ends earlier or later, and one from before the hold was kept
/// has none.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn money_seen_ignores_the_hold_of_another_request(pool: PgPool) {
    for (minutes, money) in [Some(-25), Some(25), None]
        .into_iter()
        .flat_map(|minutes| ON_ITS_WAY.map(|money| (minutes, money)))
    {
        let f = fixture(pool.clone(), Setup::both()).await;
        let active = active_order(&f).await;
        let order_id = active.order.order_id.clone();
        let expected = full_bind_hold(&pool, &order_id).await;
        let changed = sqlx::query(
            "UPDATE orders SET paykit_bind_hold_expires_at = $2, \
             paykit_bind_hold_invoice_id = $3 WHERE id = $1 AND paykit_bind_hold_invoice_id = $4",
        )
        .bind(uuid(&order_id))
        .bind(minutes.map(|minutes| expected + Duration::minutes(minutes)))
        .bind(minutes.map(|_| Uuid::new_v4()))
        .bind(active.invoice)
        .execute(&pool)
        .await
        .expect("another request's hold");
        assert_eq!(changed.rows_affected(), 1);

        let hold = report_on_its_way(&f, &active, money, 1).await;
        assert_eq!(hold, Some(expected), "{money:?}, {minutes:?} minutes");
    }
}

/// An auction winner's hold and reservation end where they did before.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn money_seen_on_an_auction_order_leaves_its_reservation(pool: PgPool) {
    let reservation_end = |order_id: String| {
        let pool = pool.clone();
        async move {
            sqlx::query_scalar::<_, DateTime<Utc>>(
                "SELECT r.expires_at FROM orders o JOIN reservations r \
                 ON r.listing_aggregate_id = o.auction_aggregate_id \
                 AND r.buyer_pubky = o.buyer_pubky WHERE o.id = $1",
            )
            .bind(uuid(&order_id))
            .fetch_one(&pool)
            .await
            .expect("reservation")
        }
    };
    for (n, money) in ON_ITS_WAY.into_iter().enumerate() {
        let f = fixture(pool.clone(), Setup::both()).await;
        let active = active_auction_order(&f, n as u64 + 1).await;
        let order_id = active.order.order_id.clone();
        let hold = hold_expires_at(&pool, &order_id).await;
        let end = reservation_end(order_id.clone()).await;
        let after = report_on_its_way(&f, &active, money, 1).await;
        assert_eq!(after, hold, "{money:?}");
        assert_eq!(reservation_end(order_id).await, end, "{money:?}");
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn too_little_time_after_a_refusal_starts_no_payment(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    assert_eq!(refuse(&f, &active, at(1)).await, 1);
    let prepared = prepare_calls(&f.paykit);
    // A Paykit request needs time to be published on top of the payment.
    for (method, seconds) in [
        ("paykit", 535),
        ("paykit", 0),
        ("paypal", 295),
        ("paypal", 0),
    ] {
        if method == "paypal" {
            put_config(
                &f.app,
                &f.seller.token,
                json!({ "bitcoin_enabled": true, "paypal_merchant_email": "merchant@example.com" }),
            )
            .await;
        }
        let left = shorten_hold(&f, &order_id, seconds).await;
        let (status, body) = bind(&f, &order_id, method).await;
        assert_eq!(status, StatusCode::CONFLICT, "{method} {seconds}: {body}");
        assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
        assert_eq!(
            body["error"]["reason"],
            json!("hold_unavailable"),
            "{method} {seconds}"
        );
        assert_eq!(facts(&pool, &order_id).await.payment_method, None);
        assert_eq!(hold_expires_at(&pool, &order_id).await, Some(left));
    }
    assert_eq!(
        prepare_calls(&f.paykit),
        prepared,
        "no request was prepared"
    );
}

/// A request whose publication slipped would end after the hold: it is never
/// published.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_new_request_published_too_late_for_the_hold_is_voided(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    assert_eq!(refuse(&f, &active, at(1)).await, 1);
    let (status, body) = bind(&f, &order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let activations = |paykit: &FakePaykit| {
        paykit
            .calls()
            .iter()
            .filter(|call| call.path == "/marketplace/payment-requests/activate")
            .count()
    };
    let before = activations(&f.paykit);
    f.app.clock.advance_seconds(200);
    drain(&f).await;
    assert_eq!(activations(&f.paykit), before);
    assert_eq!(facts(&pool, &order_id).await.payment_method, None);
}

type Report = (PaykitStatusOutcome, Option<PaykitDeliveryState>);

/// A status route that takes its time over one request: it says when it was
/// asked and answers when told to. Every other request answers at once.
struct SlowStatus {
    payments: Arc<PaymentsRuntime>,
    slow: Uuid,
    report: Mutex<Option<Report>>,
    asked: Arc<Notify>,
    answer: Arc<Notify>,
}

impl SlowStatus {
    fn paykit(&self) -> &PaykitClient {
        self.payments.paykit.as_ref().expect("client")
    }
}

impl PaykitStatusSource for SlowStatus {
    fn status<'a>(
        &'a self,
        _seller_pubky: &'a str,
        _reference: &'a str,
    ) -> Pin<Box<dyn Future<Output = PaykitStatusOutcome> + Send + 'a>> {
        unreachable!("upstream requests are polled by invoice")
    }

    fn status_for<'a>(
        &'a self,
        seller_pubky: &'a str,
        reference: &'a str,
        api: PaykitApi,
        invoice_id: Uuid,
        expected_deadline: Option<DateTime<Utc>>,
        order_cancelled: bool,
    ) -> Pin<Box<dyn Future<Output = Report> + Send + 'a>> {
        Box::pin(async move {
            let report = if invoice_id == self.slow {
                self.report.lock().expect("report lock").take()
            } else {
                None
            };
            match report {
                Some(report) => {
                    self.asked.notify_one();
                    self.answer.notified().await;
                    report
                }
                None => {
                    self.paykit()
                        .status_for(
                            seller_pubky,
                            reference,
                            api,
                            invoice_id,
                            expected_deadline,
                            order_cancelled,
                        )
                        .await
                }
            }
        })
    }
}

/// A report on a request that was refused while the poll was on its way
/// changes nothing on the request that replaced it.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_slow_report_on_a_refused_request_leaves_the_new_one_alone(pool: PgPool) {
    let confirmed = |bitcoin, usdt, paid_asset| StatusSpec {
        payment_state: "confirmed",
        bitcoin,
        usdt,
        paid_asset,
    };
    for confirmation in [PaymentConfirmation::Automatic, PaymentConfirmation::Seller] {
        let f = fixture_confirmed_by(pool.clone(), Setup::both(), confirmation).await;
        for (name, spec) in [
            (
                "bitcoin detected",
                Some(StatusSpec {
                    payment_state: "detected",
                    bitcoin: Some(bitcoin_leg(0, true)),
                    usdt: None,
                    paid_asset: None,
                }),
            ),
            (
                "bitcoin confirmed",
                Some(confirmed(Some(bitcoin_leg(3, true)), None, Some("BTC"))),
            ),
            (
                "another bitcoin amount",
                Some(confirmed(Some(bitcoin_leg(3, false)), None, None)),
            ),
            (
                "usdt detected",
                Some(StatusSpec {
                    payment_state: "detected",
                    bitcoin: None,
                    usdt: Some(usdt_leg(0, true, true, false)),
                    paid_asset: None,
                }),
            ),
            (
                "usdt confirmed",
                Some(confirmed(
                    None,
                    Some(usdt_leg(1, true, true, false)),
                    Some("USDT"),
                )),
            ),
            (
                "both rails",
                Some(confirmed(
                    Some(bitcoin_leg(3, true)),
                    Some(usdt_leg(1, true, true, false)),
                    Some("BTC"),
                )),
            ),
            ("a broken request", None),
        ] {
            let case = format!("{name}, confirmed by {}", confirmation.as_str());
            let first = active_order(&f).await;
            let payments = f.app.state.payments.clone().expect("payments runtime");
            let report = match spec {
                None => (
                    PaykitStatusOutcome::ManualReview {
                        reason: "recovery_required".to_string(),
                        observation: None,
                    },
                    Some(PaykitDeliveryState::Delivered),
                ),
                Some(spec) => {
                    f.paykit.set_marketplace_status(
                        first.invoice,
                        status_body(first.invoice, first.deadline, spec),
                    );
                    payments
                        .paykit
                        .as_ref()
                        .expect("client")
                        .status_for(
                            &f.seller.pubky,
                            "",
                            PaykitApi::Upstream,
                            first.invoice,
                            Some(first.deadline),
                            false,
                        )
                        .await
                }
            };
            assert_ne!(report.0, PaykitStatusOutcome::Unavailable, "{case}");
            let source = SlowStatus {
                payments,
                slow: first.invoice,
                report: Mutex::new(Some(report)),
                asked: Arc::new(Notify::new()),
                answer: Arc::new(Notify::new()),
            };
            let (asked, answer) = (source.asked.clone(), source.answer.clone());
            let slow_poll = verify_due_paykit_payments(&f.app.state, &source, at(1));
            let meanwhile = async {
                asked.notified().await;
                assert_eq!(refuse(&f, &first, at(2)).await, 1, "{case}");
                let second = bind_again(&f, first.order).await;
                answer.notify_one();
                second
            };
            let (applied, second) =
                in_time(Box::pin(async { tokio::join!(slow_poll, meanwhile) })).await;
            assert_eq!(applied.expect("the slow poll runs"), 0, "{case}");

            let order_id = &second.order.order_id;
            let stored = facts(&pool, order_id).await;
            assert_eq!(stored.state, "pending_payment", "{case}");
            assert_eq!(
                stored.paykit_request_state.as_deref(),
                Some("pending"),
                "{case}"
            );
            assert_eq!(stored.paykit_invoice_id, Some(second.invoice), "{case}");
            assert_eq!(stored.payment_asset, None, "{case}");
            assert_eq!(
                payment_row(&pool, order_id).await,
                (
                    "awaiting_entitlement".to_string(),
                    quoted_sats() as i64,
                    "SAT".to_string(),
                    0,
                    None
                ),
                "{case}"
            );
            let seen: (Option<Value>, Option<i64>, Option<String>) = sqlx::query_as(
                "SELECT paykit_observation, paykit_observed_sats, paykit_delivery_state \
                 FROM orders WHERE id = $1",
            )
            .bind(uuid(order_id))
            .fetch_one(&pool)
            .await
            .expect("order row");
            assert_eq!(seen, (None, None, None), "{case}");
            // The new request still answers for itself.
            assert_eq!(refuse(&f, &second, at(4)).await, 1, "{case}");
        }
    }
}

/// The buyer cancels while a report is on its way that already says `canceled`.
/// It was asked for while the order was open, so it is read again.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_slow_report_on_an_order_cancelled_meanwhile_is_read_again(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let mut seen = status_body(
        active.invoice,
        active.deadline,
        StatusSpec {
            payment_state: "confirmed",
            bitcoin: Some(bitcoin_leg(1, true)),
            usdt: None,
            paid_asset: Some("BTC"),
        },
    );
    seen["request_state"] = json!("canceled");
    f.paykit.set_marketplace_status(active.invoice, seen);
    let payments = f.app.state.payments.clone().expect("payments runtime");
    let report = payments
        .paykit
        .as_ref()
        .expect("client")
        .marketplace_payment_status(
            &f.seller.pubky,
            active.invoice,
            Some(active.deadline),
            false,
        )
        .await;
    let source = SlowStatus {
        payments,
        slow: active.invoice,
        report: Mutex::new(Some(report)),
        asked: Arc::new(Notify::new()),
        answer: Arc::new(Notify::new()),
    };
    let slow_poll = verify_due_paykit_payments(&f.app.state, &source, at(1));
    let meanwhile = async {
        source.asked.notified().await;
        cancel_order(&f, &active).await;
        source.answer.notify_one();
    };
    let (applied, ()) = in_time(Box::pin(async { tokio::join!(slow_poll, meanwhile) })).await;
    assert_eq!(applied.expect("the slow poll runs"), 0);

    let order_id = &active.order.order_id;
    assert_eq!(payment_row(&pool, order_id).await.0, "expired");
    assert_eq!(facts(&pool, order_id).await.state, "cancelled");
    poll_now(&f.app, at(2)).await;
    assert_eq!(payment_row(&pool, order_id).await.0, "confirmed");
    assert_eq!(facts(&pool, order_id).await.state, "paid");
}

/// The same late report after a refusal without a new choice.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_slow_delivery_report_after_a_refusal_is_dropped(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let first = active_order(&f).await;
    let source = SlowStatus {
        payments: f.app.state.payments.clone().expect("payments runtime"),
        slow: first.invoice,
        report: Mutex::new(Some((
            PaykitStatusOutcome::ActiveUndetected {
                payment_deadline: first.deadline,
                unconfirmed_bitcoin: None,
            },
            Some(PaykitDeliveryState::Delivered),
        ))),
        asked: Arc::new(Notify::new()),
        answer: Arc::new(Notify::new()),
    };
    let (asked, answer) = (source.asked.clone(), source.answer.clone());
    let slow_poll = verify_due_paykit_payments(&f.app.state, &source, at(1));
    let meanwhile = async {
        asked.notified().await;
        assert_eq!(refuse(&f, &first, at(2)).await, 1);
        answer.notify_one();
    };
    let (applied, ()) = in_time(Box::pin(async { tokio::join!(slow_poll, meanwhile) })).await;
    assert_eq!(applied.expect("the slow poll runs"), 0);
    let view = read_order(&f, &f.buyer.token, &first.order.order_id).await;
    assert_eq!(view["payment_method"], Value::Null, "{view}");
    assert!(
        view.get("paykit_delivery_state").is_none_or(Value::is_null),
        "{view}"
    );
}

/// Late Bitcoin on a refused request is found, whatever the buyer did next.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn late_bitcoin_on_a_refused_request_is_never_lost(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    for (round, next, attempt_state, review_reason, payment) in [
        (
            0,
            None,
            "late_money",
            None,
            ("manual_review", Some("late_settlement")),
        ),
        (
            1,
            Some("paykit"),
            "late_money",
            None,
            ("manual_review", Some("late_settlement")),
        ),
        (
            2,
            Some("paypal"),
            "needs_review",
            Some("other_rail"),
            ("awaiting_entitlement", None),
        ),
    ] {
        let mut active = Some(active_order(&f).await);
        let (invoice, deadline, order_id) = {
            let a = active.as_ref().expect("active order");
            assert_eq!(refuse(&f, a, at(1)).await, 1, "round {round}");
            (a.invoice, a.deadline, a.order.order_id.clone())
        };
        match next {
            Some("paykit") => {
                bind_again(&f, active.take().expect("active order").order).await;
            }
            Some(_) => {
                bind_paypal_method(&f.app, &f.seller, &f.buyer, &order_id).await;
            }
            None => {}
        }
        let mut paid = status_body(
            invoice,
            deadline,
            StatusSpec {
                payment_state: "expired",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: None,
                paid_asset: None,
            },
        );
        paid["bitcoin"]["paid_on_time"] = json!(false);
        paid["request_state"] = json!("rejected");
        f.paykit.set_marketplace_status(invoice, paid);
        assert_eq!(poll_now(&f.app, at(20)).await, 1, "round {round}");

        let attempt: (String, Option<String>) = sqlx::query_as(
            "SELECT state, review_reason FROM paykit_superseded_attempts \
             WHERE order_id = $1 AND invoice_id = $2",
        )
        .bind(uuid(&order_id))
        .bind(invoice)
        .fetch_one(&pool)
        .await
        .expect("the refused request is recorded");
        assert_eq!(
            (attempt.0.as_str(), attempt.1.as_deref()),
            (attempt_state, review_reason),
            "round {round}"
        );
        let (state, amount, currency, exponent, reason) = payment_row(&pool, &order_id).await;
        assert_eq!(
            (state.as_str(), reason.as_deref()),
            payment,
            "round {round}"
        );
        let stored = facts(&pool, &order_id).await;
        if next == Some("paypal") {
            assert_eq!(stored.payment_method.as_deref(), Some("paypal"));
            assert_eq!(
                (amount, currency.as_str(), exponent),
                (TOTAL_CENTS as i64, "USD", 2)
            );
        } else {
            assert_eq!(stored.paykit_invoice_id, Some(invoice));
            assert_eq!(stored.bitcoin_quoted_sats, Some(quoted_sats() as i64));
            assert_eq!(
                (amount, currency.as_str(), exponent),
                (quoted_sats() as i64, "SAT", 0)
            );
            if round == 0 {
                let active = active.as_ref().expect("round 0 keeps active");
                let paid_resolution = json!({ "outcome": "paid" });
                let key = Some(Uuid::new_v4());
                let (status, body) =
                    resolve_call(&f.app, &f.seller.token, &order_id, key, &paid_resolution).await;
                assert_eq!(status, StatusCode::OK, "round 0 accept: {body}");
                let accepted = facts(&pool, &order_id).await;
                assert_eq!(accepted.state, "paid", "round 0 after seller acceptance");
                assert_eq!(
                    accepted.paykit_second_rail_at, None,
                    "round 0 after seller acceptance"
                );
                assert_eq!(receipts(&pool, &order_id).await, 1);
                assert_eq!(payment_confirmed_events(&pool, &order_id).await, 1);

                let mut leg = not_credited_leg("late", false);
                leg["tx_hash"] = json!(transfer_for(active));
                let mut both = status_body(
                    invoice,
                    deadline,
                    StatusSpec {
                        payment_state: "expired",
                        bitcoin: Some(bitcoin_leg(3, true)),
                        usdt: Some(leg),
                        paid_asset: None,
                    },
                );
                both["bitcoin"]["paid_on_time"] = json!(false);
                both["request_state"] = json!("rejected");
                f.paykit.set_marketplace_status(invoice, both);
                poll_now(&f.app, at(25)).await;
                assert_eq!(
                    with_operator(&pool, &order_id).await,
                    [transfer_for(active)],
                    "delayed USDT on accepted late Bitcoin must reach an operator"
                );
                let after_usdt = facts(&pool, &order_id).await;
                assert_eq!(after_usdt.state, "paid");
                assert_eq!(after_usdt.payment_method.as_deref(), Some("paykit"));
                assert_eq!(after_usdt.payment_asset.as_deref(), Some("BTC"));
                assert!(after_usdt.paykit_second_rail_at.is_some());
                assert_eq!(receipts(&pool, &order_id).await, 1);
                assert_eq!(payment_confirmed_events(&pool, &order_id).await, 1);

                // Polling again does not duplicate the review or credit.
                poll_now(&f.app, at(26)).await;
                assert_eq!(
                    with_operator(&pool, &order_id).await,
                    [transfer_for(active)]
                );
                assert_eq!(receipts(&pool, &order_id).await, 1);
                assert_eq!(payment_confirmed_events(&pool, &order_id).await, 1);
            }
        }
    }
}

/// Short or abandoned Bitcoin on a refused USD request keeps watching for
/// delayed USDT. A Bitcoin-only request keeps its original terms.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn delayed_usdt_after_seller_accepts_short_bitcoin_on_a_refused_request_and_exceptions(
    pool: PgPool,
) {
    // 1. Short Bitcoin on a refused USD request, accepted by the seller, then delayed USDT.
    let f = fixture(pool.clone(), Setup::both()).await;
    let short_active = active_order(&f).await;
    let short_order_id = short_active.order.order_id.clone();
    assert_eq!(refuse(&f, &short_active, at(1)).await, 1);
    let mut short_btc = status_body(
        short_active.invoice,
        short_active.deadline,
        StatusSpec {
            payment_state: "confirmed",
            bitcoin: Some(bitcoin_leg(2, false)),
            usdt: None,
            paid_asset: None,
        },
    );
    short_btc["request_state"] = json!("rejected");
    f.paykit
        .set_marketplace_status(short_active.invoice, short_btc);
    assert_eq!(poll_now(&f.app, at(2)).await, 1);
    assert_eq!(
        payment_and_reason(&pool, &short_order_id).await,
        ("manual_review".into(), Some("amount_mismatch".into()))
    );
    let (status, body) = resolve_call(
        &f.app,
        &f.seller.token,
        &short_order_id,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "paid" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "accept short BTC: {body}");
    let short_accepted = facts(&pool, &short_order_id).await;
    assert_eq!(short_accepted.state, "paid", "short BTC accepted");
    assert_eq!(
        short_accepted.paykit_second_rail_at, None,
        "short BTC accepted"
    );
    assert_eq!(receipts(&pool, &short_order_id).await, 1);
    assert_eq!(payment_confirmed_events(&pool, &short_order_id).await, 1);

    let mut leg = usdt_leg(1, true, true, false);
    leg["tx_hash"] = json!(transfer_for(&short_active));
    let mut both = status_body(
        short_active.invoice,
        short_active.deadline,
        StatusSpec {
            payment_state: "confirmed",
            bitcoin: Some(bitcoin_leg(2, false)),
            usdt: Some(leg),
            paid_asset: Some("USDT"),
        },
    );
    both["request_state"] = json!("rejected");
    f.paykit.set_marketplace_status(short_active.invoice, both);
    poll_now(&f.app, at(3)).await;
    assert_eq!(
        with_operator(&pool, &short_order_id).await,
        [transfer_for(&short_active)],
        "delayed USDT on accepted short Bitcoin must reach an operator"
    );
    let short_after = facts(&pool, &short_order_id).await;
    assert_eq!(short_after.state, "paid");
    assert_eq!(short_after.payment_method.as_deref(), Some("paykit"));
    assert_eq!(short_after.payment_asset.as_deref(), Some("BTC"));
    assert!(short_after.paykit_second_rail_at.is_some());
    assert_eq!(receipts(&pool, &short_order_id).await, 1);
    assert_eq!(payment_confirmed_events(&pool, &short_order_id).await, 1);

    // 2. Abandoned observation path: late Bitcoin on a refused USD request is
    // abandoned by the seller, and delayed USDT inside the observation window
    // still reaches an operator without crediting the cancelled order.
    let abandoned_active = active_order(&f).await;
    let abandoned_order_id = abandoned_active.order.order_id.clone();
    assert_eq!(refuse(&f, &abandoned_active, at(4)).await, 1);
    let mut abandoned_btc = status_body(
        abandoned_active.invoice,
        abandoned_active.deadline,
        StatusSpec {
            payment_state: "expired",
            bitcoin: Some(bitcoin_leg(3, true)),
            usdt: None,
            paid_asset: None,
        },
    );
    abandoned_btc["bitcoin"]["paid_on_time"] = json!(false);
    abandoned_btc["request_state"] = json!("rejected");
    f.paykit
        .set_marketplace_status(abandoned_active.invoice, abandoned_btc);
    assert_eq!(poll_now(&f.app, at(10)).await, 1);
    assert_eq!(
        payment_and_reason(&pool, &abandoned_order_id).await,
        ("manual_review".into(), Some("late_settlement".into()))
    );
    resolve_review(&f, &abandoned_order_id, "abandoned").await;
    assert_eq!(facts(&pool, &abandoned_order_id).await.state, "cancelled");
    assert_eq!(receipts(&pool, &abandoned_order_id).await, 0);
    assert_eq!(
        payment_confirmed_events(&pool, &abandoned_order_id).await,
        0
    );

    let mut abandoned_usdt_leg = not_credited_leg("late", false);
    abandoned_usdt_leg["tx_hash"] = json!(transfer_for(&abandoned_active));
    let mut abandoned_both = status_body(
        abandoned_active.invoice,
        abandoned_active.deadline,
        StatusSpec {
            payment_state: "expired",
            bitcoin: Some(bitcoin_leg(3, true)),
            usdt: Some(abandoned_usdt_leg),
            paid_asset: None,
        },
    );
    abandoned_both["bitcoin"]["paid_on_time"] = json!(false);
    abandoned_both["request_state"] = json!("rejected");
    f.paykit
        .set_marketplace_status(abandoned_active.invoice, abandoned_both);
    poll_now(&f.app, at(12)).await;
    assert_eq!(
        with_operator(&pool, &abandoned_order_id).await,
        [transfer_for(&abandoned_active)],
        "delayed USDT on abandoned late Bitcoin must reach an operator"
    );
    let abandoned_after = facts(&pool, &abandoned_order_id).await;
    assert_eq!(abandoned_after.state, "cancelled");
    assert_eq!(abandoned_after.payment_method.as_deref(), Some("paykit"));
    assert_eq!(abandoned_after.payment_asset.as_deref(), Some("BTC"));
    assert!(abandoned_after.paykit_second_rail_at.is_some());
    assert_eq!(receipts(&pool, &abandoned_order_id).await, 0);
    assert_eq!(
        payment_confirmed_events(&pool, &abandoned_order_id).await,
        0
    );

    // 3. Already-credited USDT exception: a USDT transfer already credited to
    // another order is not held a second time on the late-BTC order.
    let credited = active_order(&f).await;
    let credited_tx = transfer_for(&credited);
    report_paid_by(&f, credited_tx.clone(), &credited);
    poll_now(&f.app, at(14)).await;
    assert_eq!(facts(&pool, &credited.order.order_id).await.state, "paid");

    let late_active = active_order(&f).await;
    let late_order_id = late_active.order.order_id.clone();
    assert_eq!(refuse(&f, &late_active, at(15)).await, 1);
    let mut late_btc = status_body(
        late_active.invoice,
        late_active.deadline,
        StatusSpec {
            payment_state: "expired",
            bitcoin: Some(bitcoin_leg(3, true)),
            usdt: None,
            paid_asset: None,
        },
    );
    late_btc["bitcoin"]["paid_on_time"] = json!(false);
    late_btc["request_state"] = json!("rejected");
    f.paykit
        .set_marketplace_status(late_active.invoice, late_btc);
    assert_eq!(poll_now(&f.app, at(20)).await, 1);
    let (status, body) = resolve_call(
        &f.app,
        &f.seller.token,
        &late_order_id,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "paid" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "accept late BTC: {body}");

    let mut duplicate_leg = not_credited_leg("late", false);
    duplicate_leg["tx_hash"] = json!(credited_tx);
    let mut both_dup = status_body(
        late_active.invoice,
        late_active.deadline,
        StatusSpec {
            payment_state: "expired",
            bitcoin: Some(bitcoin_leg(3, true)),
            usdt: Some(duplicate_leg),
            paid_asset: None,
        },
    );
    both_dup["bitcoin"]["paid_on_time"] = json!(false);
    both_dup["request_state"] = json!("rejected");
    f.paykit
        .set_marketplace_status(late_active.invoice, both_dup);
    poll_now(&f.app, at(25)).await;
    assert!(with_operator(&pool, &late_order_id).await.is_empty());
    assert_eq!(
        facts(&pool, &late_order_id).await.paykit_second_rail_at,
        None
    );
    assert_eq!(receipts(&pool, &late_order_id).await, 1);
    assert_eq!(payment_confirmed_events(&pool, &late_order_id).await, 1);

    // 4. Legacy BTC-only bind control (`method: "bitcoin"` on a USD order):
    // the paid request keeps its own terms even if the buyer switched to Paykit.
    for switch in [false, true] {
        let f_btc_only = fixture(pool.clone(), Setup::both()).await;
        let btc_only_order = checkout_usd(&f_btc_only).await;
        let (status, body) = bind(&f_btc_only, &btc_only_order.order_id, "bitcoin").await;
        assert_eq!(status, StatusCode::OK, "legacy bitcoin bind: {body}");
        drain(&f_btc_only).await;
        let btc_only_bound = facts(&pool, &btc_only_order.order_id).await;
        let btc_only = Active {
            invoice: btc_only_bound
                .paykit_invoice_id
                .expect("bitcoin invoice pinned"),
            deadline: btc_only_bound
                .paykit_expires_at
                .expect("bitcoin deadline pinned"),
            order: btc_only_order,
        };
        let btc_only_id = btc_only.order.order_id.clone();
        assert_eq!(refuse(&f_btc_only, &btc_only, at(1)).await, 1);
        if switch {
            let newer = bind_again(&f_btc_only, btc_only.order).await;
            assert_ne!(newer.invoice, btc_only.invoice);
            f_btc_only.paykit.set_marketplace_status(
                newer.invoice,
                nothing_observed(newer.invoice, newer.deadline),
            );
        }
        let mut late_btc_only = status_body(
            btc_only.invoice,
            btc_only.deadline,
            StatusSpec {
                payment_state: "expired",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: None,
                paid_asset: None,
            },
        );
        late_btc_only["accepted_assets"] = json!(["BTC"]);
        late_btc_only["payment_amounts"] = json!({ "BTC": quoted_sats() });
        late_btc_only["bitcoin"]["paid_on_time"] = json!(false);
        late_btc_only["request_state"] = json!("rejected");
        f_btc_only
            .paykit
            .set_marketplace_status(btc_only.invoice, late_btc_only);
        assert_eq!(poll_now(&f_btc_only.app, at(20)).await, 1);
        assert_eq!(
            payment_and_reason(&pool, &btc_only_id).await,
            ("manual_review".into(), Some("late_settlement".into()))
        );
        let (status, body) = resolve_call(
            &f_btc_only.app,
            &f_btc_only.seller.token,
            &btc_only_id,
            Some(Uuid::new_v4()),
            &json!({ "outcome": "paid" }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "accept legacy BTC: {body}");
        let btc_only_facts = facts(&pool, &btc_only_id).await;
        assert_eq!(btc_only_facts.state, "paid");
        assert_eq!(btc_only_facts.paykit_invoice_id, Some(btc_only.invoice));
        assert_eq!(btc_only_facts.payment_method.as_deref(), Some("bitcoin"));
        assert_eq!(btc_only_facts.payment_asset, None);
        let view = read_order(&f_btc_only, &f_btc_only.seller.token, &btc_only_id).await;
        assert!(view.get("payment_quote_basis").is_none(), "{view}");
        assert_eq!(receipts(&pool, &btc_only_id).await, 1);
    }

    // 5. A SAT-priced auction bound through Paykit can still receive USDT
    // after the seller accepts Bitcoin, with or without another bind.
    let f_auction = fixture(pool.clone(), Setup::both()).await;
    let auction = active_auction_order(&f_auction, 1).await;
    let auction_id = auction.order.order_id.clone();
    assert_eq!(
        refuse(
            &f_auction,
            &auction,
            auction.deadline - Duration::minutes(10)
        )
        .await,
        1
    );
    let mut late_auction = status_body(
        auction.invoice,
        auction.deadline,
        StatusSpec {
            payment_state: "expired",
            bitcoin: Some(bitcoin_leg(3, true)),
            usdt: None,
            paid_asset: None,
        },
    );
    late_auction["bitcoin"]["paid_on_time"] = json!(false);
    late_auction["request_state"] = json!("rejected");
    f_auction
        .paykit
        .set_marketplace_status(auction.invoice, late_auction.clone());
    assert_eq!(
        poll_now(&f_auction.app, auction.deadline - Duration::minutes(1)).await,
        1
    );
    assert_eq!(
        payment_and_reason(&pool, &auction_id).await,
        ("manual_review".into(), Some("late_settlement".into()))
    );
    let (status, body) = resolve_call(
        &f_auction.app,
        &f_auction.seller.token,
        &auction_id,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "paid" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "accept auction late BTC: {body}");
    let auction_facts = facts(&pool, &auction_id).await;
    assert_eq!(auction_facts.state, "paid");
    assert_eq!(auction_facts.payment_method.as_deref(), Some("paykit"));
    assert_eq!(auction_facts.payment_asset.as_deref(), Some("BTC"));
    let mut leg = not_credited_leg("late", false);
    leg["tx_hash"] = json!(transfer_for(&auction));
    late_auction["usdt_arbitrum"] = leg;
    f_auction
        .paykit
        .set_marketplace_status(auction.invoice, late_auction);
    poll_now(&f_auction.app, auction.deadline + Duration::minutes(1)).await;
    assert_eq!(
        with_operator(&pool, &auction_id).await,
        [transfer_for(&auction)]
    );
    assert_eq!(receipts(&pool, &auction_id).await, 1);

    let f_rebind = fixture(pool.clone(), Setup::both()).await;
    let rebind_auction = active_auction_order(&f_rebind, 2).await;
    let rebind_auction_id = rebind_auction.order.order_id.clone();
    assert_eq!(
        refuse(
            &f_rebind,
            &rebind_auction,
            rebind_auction.deadline - Duration::minutes(10),
        )
        .await,
        1
    );
    let second = bind_again(&f_rebind, rebind_auction.order).await;
    f_rebind.paykit.set_marketplace_status(
        second.invoice,
        nothing_observed(second.invoice, second.deadline),
    );
    let mut late_rebind = status_body(
        rebind_auction.invoice,
        rebind_auction.deadline,
        StatusSpec {
            payment_state: "expired",
            bitcoin: Some(bitcoin_leg(3, true)),
            usdt: None,
            paid_asset: None,
        },
    );
    late_rebind["bitcoin"]["paid_on_time"] = json!(false);
    late_rebind["request_state"] = json!("rejected");
    f_rebind
        .paykit
        .set_marketplace_status(rebind_auction.invoice, late_rebind);
    assert_eq!(
        poll_now(
            &f_rebind.app,
            rebind_auction.deadline - Duration::minutes(1)
        )
        .await,
        1
    );
    let rebind_facts = facts(&pool, &rebind_auction_id).await;
    assert_eq!(rebind_facts.payment_method.as_deref(), Some("paykit"));
    assert_eq!(rebind_facts.payment_asset.as_deref(), Some("BTC"));
}

/// With no method on a historical SAT request, only a dual offer proves a
/// Paykit bind. Its replacement offers Bitcoin alone, and vice versa.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_released_sat_request_uses_its_own_offer_after_upgrade(pool: PgPool) {
    for (historical, dual) in [(true, false), (true, true), (false, false)] {
        let f = sat_fixture(pool.clone(), Setup::both()).await;
        if !dual {
            f.paykit.set_receivable(&f.seller.pubky, &["BTC"]);
        }
        let order = create_sat_order(&f.app, &f.seller, &f.buyer).await;
        let id = order.order_id.clone();
        let (status, body) = bind(&f, &id, "paykit").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let terms = &body["order"];
        assert_eq!(terms["payment_amounts"]["USDT"].is_number(), dual);
        drain(&f).await;
        let bound = facts(&pool, &id).await;
        let invoice = bound.paykit_invoice_id.expect("invoice");
        let deadline = bound.paykit_expires_at.expect("deadline");
        let mut report = nothing_observed(invoice, deadline);
        report["request_state"] = json!("rejected");
        report["accepted_assets"] = terms["accepted_assets"].clone();
        report["payment_amounts"] = terms["payment_amounts"].clone();
        f.paykit.set_marketplace_status(invoice, report.clone());
        assert_eq!(poll_now(&f.app, at(1)).await, 1);
        if historical {
            let cleared = sqlx::query(
                "UPDATE paykit_superseded_attempts SET bound_method = NULL \
                 WHERE order_id = $1 AND invoice_id = $2",
            )
            .bind(uuid(&id))
            .bind(invoice)
            .execute(&pool)
            .await
            .expect("simulate a pre-upgrade row");
            assert_eq!(cleared.rows_affected(), 1);
        }
        f.paykit.set_receivable(&f.seller.pubky, &["BTC", "USDT"]);
        let next = if dual { "bitcoin" } else { "paykit" };
        let second = bind_replacement(&f, order, next).await;
        let replacement = read_order(&f, &f.buyer.token, &id).await;
        let mut other = nothing_observed(second.invoice, second.deadline);
        if dual {
            other["accepted_assets"] = json!(["BTC"]);
            other["payment_amounts"] = json!({ "BTC": terms["payment_amounts"]["BTC"] });
        } else {
            assert_eq!(replacement["accepted_assets"], json!(["BTC", "USDT"]));
            other["payment_amounts"] = replacement["payment_amounts"].clone();
        }
        f.paykit.set_marketplace_status(second.invoice, other);
        report["payment_state"] = json!("expired");
        report["bitcoin"] = bitcoin_leg(3, true);
        report["bitcoin"]["paid_on_time"] = json!(false);
        report["bitcoin"]["observed_sats"] = terms["payment_amounts"]["BTC"].clone();
        f.paykit.set_marketplace_status(invoice, report.clone());
        assert_eq!(poll_now(&f.app, at(20)).await, 1);
        resolve_review(&f, &id, "paid").await;
        let restored = facts(&pool, &id).await;
        assert_eq!(restored.paykit_invoice_id, Some(invoice));
        let method = if historical && !dual {
            "bitcoin"
        } else {
            "paykit"
        };
        assert_eq!(restored.payment_method.as_deref(), Some(method));
        let view = read_order(&f, &f.buyer.token, &id).await;
        assert_eq!(
            view.get("payment_quote_basis").is_some(),
            method == "paykit"
        );
        assert!(view["payment_amounts"].get("USDT").is_none());

        // A USDT leg alone cannot override a Bitcoin-only offer.
        report["usdt_arbitrum"] = not_credited_leg("late", false);
        report["usdt_arbitrum"]["tx_hash"] = json!(new_refund_hash());
        f.paykit.set_marketplace_status(invoice, report.clone());
        poll_now(&f.app, at(25)).await;
        assert_eq!(with_operator(&pool, &id).await.len(), usize::from(dual));
        if !dual {
            let fields = report.as_object_mut().expect("status");
            fields.remove("accepted_assets");
            fields.remove("payment_amounts");
            f.paykit.set_marketplace_status(invoice, report.clone());
            poll_now(&f.app, at(26)).await;
            assert!(with_operator(&pool, &id).await.is_empty());
        }
        if !historical && !dual {
            // Even if the server wrongly echoes the replacement's dual offer on
            // the paid invoice, the extra transfer is only for an operator.
            report["accepted_assets"] = replacement["accepted_assets"].clone();
            report["payment_amounts"] = replacement["payment_amounts"].clone();
            f.paykit.set_marketplace_status(invoice, report);
            poll_now(&f.app, at(27)).await;
            assert_eq!(with_operator(&pool, &id).await.len(), 1);
            let after = read_order(&f, &f.buyer.token, &id).await;
            assert_eq!(after["accepted_assets"], json!(["BTC"]));
            assert_eq!(after["payment_amounts"], view["payment_amounts"]);
            assert_eq!(after["payment_asset"], json!("BTC"));
            assert_eq!(after["payment_quote_basis"], view["payment_quote_basis"]);
        }
        assert_eq!(receipts(&pool, &id).await, 1);
        assert_eq!(payment_confirmed_events(&pool, &id).await, 1);
    }
}

/// Paykit sees Bitcoin on time on a request that the buyer refused before.
fn paid_after_refusal(active: &Active, confirmations: u32) -> Value {
    let payment_state = ["detected", "confirmed"][usize::from(confirmations > 0)];
    let mut report = status_body(
        active.invoice,
        active.deadline,
        StatusSpec {
            payment_state,
            bitcoin: Some(bitcoin_leg(confirmations, true)),
            usdt: None,
            paid_asset: Some("BTC"),
        },
    );
    report["request_state"] = json!("rejected");
    report
}

async fn receipts(pool: &PgPool, order_id: &str) -> i64 {
    let sql = "SELECT COUNT(*) FROM receipts WHERE order_id = $1";
    count(pool, sql, order_id).await
}

/// The buyer refuses a request, chooses no other payment and pays it on time all
/// the same. The payment pays the order once, with its first block, whatever is
/// reported of it before and after. USDT that comes later goes to an operator.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_payment_on_time_after_a_refusal_pays_the_order_once(pool: PgPool) {
    for auction in [false, true] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let active = if auction {
            active_auction_order(&f, 1).await
        } else {
            active_order(&f).await
        };
        let order_id = &active.order.order_id;
        assert_eq!(refuse(&f, &active, at(1)).await, 1, "auction: {auction}");
        let hold = hold_expires_at(&pool, order_id).await;
        let mut gone = nothing_observed(active.invoice, active.deadline);
        gone["request_state"] = json!("rejected");

        let seen = paid_after_refusal(&active, 0);
        for (poll, report) in [(2, seen), (3, gone.clone())] {
            f.paykit.set_marketplace_status(active.invoice, report);
            assert_eq!(poll_now(&f.app, at(poll)).await, 0, "auction: {auction}");
            let stored = facts(&pool, order_id).await;
            assert_eq!(stored.state, "pending_payment", "auction: {auction}");
            assert_eq!(stored.payment_method, None, "the buyer can still choose");
            assert_eq!(hold_expires_at(&pool, order_id).await, hold);
        }

        let block = paid_after_refusal(&active, 1);
        let more_blocks = paid_after_refusal(&active, 3);
        for (poll, report) in [(4, block), (5, gone), (6, more_blocks)] {
            f.paykit.set_marketplace_status(active.invoice, report);
            poll_now(&f.app, at(poll)).await;
            let case = format!("auction: {auction}, poll {poll}");
            assert_eq!(facts(&pool, order_id).await.state, "paid", "{case}");
            assert_eq!(receipts(&pool, order_id).await, 1, "{case}");
            assert_eq!(payment_confirmed_events(&pool, order_id).await, 1);
            assert_eq!(
                held_attempts(&pool, order_id).await,
                [("late_money".into(), None)],
                "{case}"
            );
        }

        assert_paid_with_bitcoin(&f, &active, "before USDT").await;
        let mut leg = usdt_leg(1, true, true, false);
        leg["tx_hash"] = json!(transfer_for(&active));
        let mut both = bitcoin_beside(&active, Some(leg), "BTC");
        both["request_state"] = json!("rejected");
        f.paykit.set_marketplace_status(active.invoice, both);
        poll_now(&f.app, at(7)).await;
        assert_eq!(
            with_operator(&pool, order_id).await,
            [transfer_for(&active)]
        );
        assert_eq!(facts(&pool, order_id).await.state, "paid");
        assert_eq!(receipts(&pool, order_id).await, 1);
    }
}

/// Such a payment is the seller's to decide about as soon as one thing differs:
/// it is late or of another amount, the buyer has chosen another payment since,
/// the seller confirms payments themselves, or the item can't be taken.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_payment_after_a_refusal_waits_for_the_seller_if_anything_differs(pool: PgPool) {
    for case in [
        "late",
        "another amount",
        "PayPal begun",
        "another request begun",
        "another request active",
        "another request refused",
        "the seller confirms every payment",
        "the seller confirms Bitcoin",
        "the item's hold is broken",
        "the item is sold",
    ] {
        let confirmation = match case {
            "the seller confirms every payment" => PaymentConfirmation::Seller,
            _ => PaymentConfirmation::Automatic,
        };
        let f = fixture_confirmed_by(pool.clone(), Setup::both(), confirmation).await;
        let active = active_order(&f).await;
        let order_id = active.order.order_id.clone();
        assert_eq!(refuse(&f, &active, at(1)).await, 1, "{case}");
        let mut report = paid_after_refusal(&active, 1);
        let (invoice, deadline) = (active.invoice, active.deadline);
        let mut expected = ("pending_payment", "manual_review", Some("late_settlement"));
        let change_listing = async |change: &str| {
            sqlx::query(&format!(
                "UPDATE listings SET {change} WHERE aggregate_id = $1"
            ))
            .bind(listing_aggregate(&f.seller.pubky))
            .execute(&pool)
            .await
            .expect("the listing changes");
        };
        match case {
            "late" | "another amount" => {
                report["bitcoin"]["paid_on_time"] = json!(false);
                report["paid_asset"] = Value::Null;
                if case == "late" {
                    report["payment_state"] = json!("expired");
                } else {
                    report["bitcoin"]["amount_matched"] = json!(false);
                    expected.2 = Some("amount_mismatch");
                }
            }
            "PayPal begun" => {
                bind_paypal_method(&f.app, &f.seller, &f.buyer, &order_id).await;
                expected = ("pending_payment", "awaiting_entitlement", None);
            }
            "another request begun" => {
                let (status, body) = bind(&f, &order_id, "paykit").await;
                assert_eq!(status, StatusCode::OK, "{case}: {body}");
            }
            "another request active" => {
                bind_again(&f, active.order).await;
            }
            "another request refused" => {
                let second = bind_again(&f, active.order).await;
                assert_eq!(refuse(&f, &second, at(2)).await, 1, "{case}");
            }
            "the seller confirms Bitcoin" => {
                sqlx::query("UPDATE orders SET seller_confirms_bitcoin = TRUE WHERE id = $1")
                    .bind(uuid(&order_id))
                    .execute(&pool)
                    .await
                    .expect("the seller's option");
            }
            "the item's hold is broken" => {
                change_listing(
                    "available_quantity = available_quantity + reserved_quantity, \
                     reserved_quantity = 0",
                )
                .await;
            }
            "the item is sold" => {
                expire_due_payment_windows(&f.app.state, deadline + Duration::minutes(2))
                    .await
                    .expect("expiry runs");
                change_listing(
                    "available_quantity = 0, reserved_quantity = 0, \
                     sold_quantity = total_quantity, state = 'sold'",
                )
                .await;
                expected = ("cancelled", "manual_review", Some("refund_required"));
            }
            _ => {}
        }
        f.paykit.set_marketplace_status(invoice, report);
        assert_eq!(poll_now(&f.app, at(20)).await, 1, "{case}");
        let (payment, reason) = payment_and_reason(&pool, &order_id).await;
        let state = facts(&pool, &order_id).await.state;
        assert_eq!(
            (state.as_str(), payment.as_str(), reason.as_deref()),
            expected,
            "{case}"
        );
        assert_eq!(receipts(&pool, &order_id).await, 0, "{case}");
        assert_eq!(
            payment_confirmed_events(&pool, &order_id).await,
            0,
            "{case}"
        );
    }
}

/// The buyer refuses two requests of an order and pays both. The last one pays
/// the order. The other payment goes to an operator.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn the_last_of_two_refused_requests_pays_the_order(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let first = active_order(&f).await;
    let order_id = first.order.order_id.clone();
    let mut on_first = paid_after_refusal(&first, 1);
    on_first["bitcoin"]["txid"] = json!("cd".repeat(32));
    let first_invoice = first.invoice;
    assert_eq!(refuse(&f, &first, at(1)).await, 1);
    let second = bind_again(&f, first.order).await;
    assert_eq!(refuse(&f, &second, at(2)).await, 1);

    let on_second = paid_after_refusal(&second, 1);
    f.paykit.set_marketplace_status(second.invoice, on_second);
    poll_now(&f.app, at(10)).await;
    assert_paid_with_bitcoin(&f, &second, "the second").await;
    assert_eq!(
        facts(&pool, &order_id).await.paykit_invoice_id,
        Some(second.invoice)
    );

    f.paykit.set_marketplace_status(first_invoice, on_first);
    poll_now(&f.app, at(30)).await;
    assert_eq!(with_operator(&pool, &order_id).await, ["cd".repeat(32)]);
    assert_paid_with_bitcoin(&f, &second, "both").await;
    assert_eq!(receipts(&pool, &order_id).await, 1);
    assert_eq!(payment_confirmed_events(&pool, &order_id).await, 1);
}

/// Once money was seen, or the order's time is over, a refusal changes nothing.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_refusal_after_money_was_seen_or_time_ran_out_gives_no_choice_back(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let detected = active_order(&f).await;
    f.paykit.set_marketplace_status(
        detected.invoice,
        status_body(
            detected.invoice,
            detected.deadline,
            StatusSpec {
                payment_state: "detected",
                bitcoin: Some(bitcoin_leg(0, true)),
                usdt: None,
                paid_asset: None,
            },
        ),
    );
    assert_eq!(poll_now(&f.app, at(1)).await, 0);
    let order_id = &detected.order.order_id;
    let before = facts(&pool, order_id).await;
    assert_eq!(before.paykit_request_state.as_deref(), Some("detected"));
    assert_eq!(refuse(&f, &detected, at(2)).await, 0);
    let after = facts(&pool, order_id).await;
    assert_eq!(after.payment_method.as_deref(), Some("paykit"));
    assert_eq!(after.paykit_request_state.as_deref(), Some("detected"));
    assert_eq!(after.revision, before.revision);

    let over = active_order(&f).await;
    let order_id = &over.order.order_id;
    let hold = hold_expires_at(&pool, order_id).await.expect("a hold");
    assert_eq!(refuse(&f, &over, hold).await, 0);
    let stored = facts(&pool, order_id).await;
    assert_eq!(stored.payment_method.as_deref(), Some("paykit"));
    expire_due_payment_windows(&f.app.state, hold)
        .await
        .expect("expiry runs");
    assert_eq!(facts(&pool, order_id).await.state, "cancelled");
}

/// A status body captured from paykit-server. Only what the capture itself
/// replaces is changed (the invoice and its two instants), plus the amounts,
/// which the capture made for a 5-cent request: they are set to this order's
/// own offer so the observed amounts equal what was offered.
fn captured_status(name: &str, invoice: Uuid, deadline: DateTime<Utc>, offer: (u64, u64)) -> Value {
    let (sats, usdt_units) = offer;
    let path = format!(
        "{}/tests/fixtures/paykit-server-pk1/status/{name}.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let mut body: Value = serde_json::from_str(
        &std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}")),
    )
    .expect("captured JSON");
    body["invoice_id"] = json!(invoice);
    body["activated_at"] =
        json!((deadline - Duration::minutes(30)).to_rfc3339_opts(SecondsFormat::Micros, true));
    body["payment_deadline"] = json!(deadline.to_rfc3339_opts(SecondsFormat::Micros, true));
    if body["payment_amounts"].get("BTC").is_some() {
        body["payment_amounts"]["BTC"] = json!(sats.to_string());
    }
    if body["payment_amounts"].get("USDT").is_some() {
        body["payment_amounts"]["USDT"] = json!(usdt_units.to_string());
    }
    if body["bitcoin"].is_object() {
        body["bitcoin"]["observed_sats"] = json!(sats);
    }
    if let Some(observed) = body["usdt_arbitrum"].get("observed_amount").cloned() {
        body["usdt_arbitrum"]["observed_amount"] = match observed.as_str() {
            Some("49999") => json!((usdt_units - 1).to_string()),
            _ => json!(usdt_units.to_string()),
        };
    }
    body
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn captured_status_bodies_drive_usdt_settlement_and_finality_end_to_end(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    let offer = (quoted_sats(), TOTAL_USDT_UNITS);
    let serve = |name: &str| {
        f.paykit.set_marketplace_status(
            active.invoice,
            captured_status(name, active.invoice, active.deadline, offer),
        )
    };

    serve("usdt-included");
    assert_eq!(poll_now(&f.app, at(1)).await, 1);
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(view["state"], json!("paid"));
    assert_eq!(view["payment_asset"], json!("USDT"));
    assert_eq!(view["payment_amount_minor"], json!(TOTAL_USDT_UNITS));
    assert_eq!(view["payment_finality"], json!("pending"));

    serve("usdt-reorged");
    poll_now(&f.app, at(2)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("reverted")
    );
    serve("usdt-included");
    poll_now(&f.app, at(3)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("pending")
    );
    serve("usdt-finalized");
    poll_now(&f.app, at(4)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("final")
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn captured_bitcoin_and_cross_rail_bodies_settle_and_review_end_to_end(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;

    let bitcoin = active_order(&f).await;
    f.paykit.set_marketplace_status(
        bitcoin.invoice,
        captured_status(
            "btc-on-dual-request",
            bitcoin.invoice,
            bitcoin.deadline,
            (quoted_sats(), TOTAL_USDT_UNITS),
        ),
    );
    assert_eq!(poll_now(&f.app, at(1)).await, 1);
    let stored = facts(&pool, &bitcoin.order.order_id).await;
    assert_eq!(stored.state, "paid");
    assert_eq!(stored.payment_asset.as_deref(), Some("BTC"));
    assert_eq!(stored.payment_finality, None);

    for (round, name, first) in [
        (2, "cross-rail-usdt-first", "USDT"),
        (3, "cross-rail-bitcoin-first", "BTC"),
    ] {
        let dual = active_order(&f).await;
        f.paykit.set_marketplace_status(
            dual.invoice,
            captured_status(
                name,
                dual.invoice,
                dual.deadline,
                (quoted_sats(), TOTAL_USDT_UNITS),
            ),
        );
        assert_eq!(poll_now(&f.app, at(round)).await, 1, "{name}");
        let stored = facts(&pool, &dual.order.order_id).await;
        assert_eq!(stored.state, "pending_payment", "{name}");
        assert_eq!(stored.payment_asset.as_deref(), Some(first), "{name}");
        let (state, _, _, _, reason) = payment_row(&pool, &dual.order.order_id).await;
        assert_eq!(
            (state.as_str(), reason.as_deref()),
            ("manual_review", Some("amount_mismatch")),
            "{name}"
        );
    }

    for (round, name) in [(4, "usdt-underpaid"), (5, "usdt-late")] {
        let short = active_order(&f).await;
        f.paykit.set_marketplace_status(
            short.invoice,
            captured_status(
                name,
                short.invoice,
                short.deadline,
                (quoted_sats(), TOTAL_USDT_UNITS),
            ),
        );
        poll_now(&f.app, at(round)).await;
        let stored = facts(&pool, &short.order.order_id).await;
        assert_ne!(stored.state, "paid", "{name}");
        assert_ne!(
            payment_row(&pool, &short.order.order_id).await.0,
            "confirmed"
        );
    }
}

// ---------------------------------------------------------------------------
// Review findings (Kimi, PR #129 at 7f067ac)
// ---------------------------------------------------------------------------

/// The database URL of the test's own database, for the admin binary.
fn test_database_url(pool: &PgPool) -> String {
    let mut url = url::Url::parse(&std::env::var("DATABASE_URL").expect("DATABASE_URL"))
        .expect("database url");
    let database = pool
        .connect_options()
        .get_database()
        .expect("test database name")
        .to_string();
    url.set_path(&format!("/{database}"));
    url.to_string()
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_review_row_without_a_satoshi_total_lists_through_the_query_and_the_admin_binary(
    pool: PgPool,
) {
    // A USDT-only seller creates a request with no satoshi total, so its
    // released attempt has total_sats = NULL.
    let f = fixture(pool.clone(), Setup::both()).await;
    put_config(
        &f.app,
        &f.seller.token,
        json!({ "bitcoin_enabled": false, "usdt_enabled": true }),
    )
    .await;
    let order = checkout_usd(&f).await;
    let order_id = order.order_id.clone();
    let (status, body) = bind(&f, &order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body["order"]["paykit_total_sats"].is_null());
    let invoice = facts(&pool, &order_id)
        .await
        .paykit_invoice_id
        .expect("invoice");
    f.paykit.fail_commands_with(409, "invoice_finalized");
    drain(&f).await;
    f.paykit.clear_command_failure();
    let deadline = Utc::now() + Duration::minutes(30);
    f.paykit.set_marketplace_status(
        invoice,
        usdt_status(invoice, deadline, usdt_leg(1, true, true, false)),
    );
    let client = f
        .app
        .state
        .payments
        .as_ref()
        .and_then(|payments| payments.paykit.as_ref())
        .expect("client");
    marketplace_service::paykit_attempts::verify_due_released_attempts(&f.app.state, client, at(1))
        .await
        .expect("released attempts poll");
    let total: Option<i64> =
        sqlx::query_scalar("SELECT total_sats FROM paykit_superseded_attempts WHERE order_id = $1")
            .bind(uuid(&order_id))
            .fetch_one(&pool)
            .await
            .expect("held row");
    assert_eq!(total, None, "a USDT-only attempt has no satoshi total");

    let listed = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("the operator queue lists a row without a total");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].total_sats, None);
    assert_eq!(listed[0].review_reason, "other_rail");

    let output = std::process::Command::new(env!("CARGO_BIN_EXE_paykit-attempts-admin"))
        .arg("list")
        .env("DATABASE_URL", test_database_url(&pool))
        .output()
        .expect("admin binary runs");
    assert!(
        output.status.success(),
        "admin list failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let line = String::from_utf8(output.stdout).expect("utf-8");
    let row: Value = serde_json::from_str(line.trim()).expect("one JSON row");
    assert_eq!(row["order_id"], json!(order_id));
    assert!(row["total_sats"].is_null(), "{row}");
    assert_eq!(row["review_reason"], json!("other_rail"));
}

/// A writer that keeps every log line for the test to read.
#[derive(Clone, Default)]
struct LogBuffer(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for LogBuffer {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("log lock").extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogBuffer {
    type Writer = LogBuffer;
    fn make_writer(&self) -> LogBuffer {
        self.clone()
    }
}

impl LogBuffer {
    fn capture() -> (Self, tracing::subscriber::DefaultGuard) {
        let buffer = Self::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(buffer.clone())
            .with_ansi(false)
            .finish();
        let guard = tracing::subscriber::set_default(subscriber);
        (buffer, guard)
    }

    fn text(&self) -> String {
        String::from_utf8(self.0.lock().expect("log lock").clone()).expect("utf-8 log")
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_fork_paykit_settlement_logs_no_alert_but_an_unknown_denomination_does(pool: PgPool) {
    let (logs, _guard) = LogBuffer::capture();
    let f = fixture(
        pool.clone(),
        Setup {
            api: PaykitApi::Fork,
            multi_asset: false,
            usdt_listed: false,
            usdt_flag: false,
            consent: false,
            usd_listing: false,
            ..Setup::both()
        },
    )
    .await;
    enable_bitcoin(&f.app, &f.paykit, &f.seller).await;
    let order = create_sat_order(&f.app, &f.seller, &f.buyer).await;
    let order_id = uuid(&order.order_id);
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    drain(&f).await;
    f.paykit.set_status(
        &attempt_reference(order_id, 1),
        common::paykit_review::status_confirmed("exclusive", true, 2),
    );
    assert_eq!(poll_now(&f.app, f.app.clock.now()).await, 1);
    assert_eq!(facts(&pool, &order.order_id).await.state, "paid");
    assert!(
        !logs.text().contains("ALERT"),
        "a routine fork settlement is quiet:\n{}",
        logs.text()
    );

    // An upstream order whose denomination is unknown and not NULL is a
    // real fault and is alerted.
    let g = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&g).await;
    sqlx::query("UPDATE orders SET paykit_asset = 'EUR' WHERE id = $1")
        .bind(uuid(&active.order.order_id))
        .execute(&pool)
        .await
        .expect("denomination");
    g.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&g.app, at(1)).await;
    assert!(
        logs.text()
            .contains("ALERT paykit order carries a denomination this build does not know"),
        "{}",
        logs.text()
    );
    assert_eq!(
        facts(&pool, &active.order.order_id).await.payment_asset,
        None
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn both_rails_without_a_named_first_rail_leaves_the_paid_rail_to_the_operator(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    // Both rails hold money, neither qualifies as paid on time: Paykit names
    // no first rail.
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, false)),
                usdt: Some(usdt_leg(1, false, false, false)),
                paid_asset: None,
            },
        ),
    );
    assert_eq!(poll_now(&f.app, at(1)).await, 1);
    let (state, _, _, _, reason) = payment_row(&pool, &order_id).await;
    assert_eq!(
        (state.as_str(), reason.as_deref()),
        ("manual_review", Some("amount_mismatch"))
    );
    let stored = facts(&pool, &order_id).await;
    assert_eq!(
        stored.payment_asset, None,
        "the service does not guess which rail was paid first"
    );
    assert_eq!(stored.payment_finality, None);
    assert!(stored.paykit_second_rail_at.is_some());
    let seller_view = {
        let (_, body) = send(
            f.app.router.clone(),
            "GET",
            &format!("/v1/orders/{order_id}"),
            Some(&f.seller.token),
            &Value::Null,
        )
        .await;
        body
    };
    assert_eq!(
        seller_view["paykit_observation"]["paid_rail_unknown"],
        json!(true)
    );
    assert!(seller_view.get("payment_asset").is_none());

    // A refund needs a rail to follow: it is refused with a named reason, the
    // seller resolves as paid or abandoned and returns each payment.
    let (status, body) = resolve_call(
        &f.app,
        &f.seller.token,
        &order_id,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "refunded", "external_refund_reference": "tx-1" }),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(
        body["error"]["reason"],
        json!("refund_rail_unknown"),
        "{body}"
    );
    assert_eq!(payment_row(&pool, &order_id).await.0, "manual_review");
    let (status, body) = resolve_call(
        &f.app,
        &f.seller.token,
        &order_id,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "abandoned", "reason": "returned both payments" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_usdt_review_refund_between_two_cents_records_the_lower_cent(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    // A matched transfer for a different amount than offered goes to review
    // with a USDT amount that is not a whole number of cents: the refunded
    // resolution records it in cents rounded down, like `refund.record_external`.
    let mut leg = usdt_leg(1, true, true, false);
    leg["observed_amount"] = json!((TOTAL_USDT_UNITS + 1).to_string());
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(active.invoice, active.deadline, leg),
    );
    poll_now(&f.app, at(1)).await;
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.payment_asset.as_deref(), Some("USDT"));
    assert_eq!(payment_row(&pool, &order_id).await.0, "manual_review");
    let address = "0xd8da6bf26964af9d7eed9e03e53415d37aa96045";
    let (status, body) = execute(
        &f.app,
        &f.buyer.token,
        &order_command(
            "refund.confirm_destination",
            &order_id,
            stored.revision,
            json!({ "address": address }),
            41,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let reference = format!("0x{}", "ef56".repeat(16));
    let (status, body) = resolve_call(
        &f.app,
        &f.seller.token,
        &order_id,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "refunded", "external_refund_reference": reference }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(view["state"], json!("refunded_external"));
    assert_eq!(view["external_refund"]["amount_minor"], json!(TOTAL_CENTS));
}

/// paykit-server's body for a confirmed USDT transfer of another amount than
/// it offered (`usdt-underpaid.json`): not matched, and no rail paid.
fn mismatched_usdt_status(active: &Active, leg: Value) -> Value {
    status_body(
        active.invoice,
        active.deadline,
        StatusSpec {
            payment_state: "confirmed",
            bitcoin: None,
            usdt: Some(leg),
            paid_asset: None,
        },
    )
}

/// A USD order whose USDT transfer carried `received` units instead of the
/// quote: manual review, the buyer's refund address, then the seller closes
/// the review as abandoned, which cancels the order with the money still to
/// return.
async fn abandoned_mismatched_usdt_order(
    f: &Fixture,
    received: u64,
    command_number: u64,
) -> String {
    let active = active_order(f).await;
    let order_id = active.order.order_id.clone();
    let mut leg = usdt_leg(1, false, true, false);
    leg["observed_amount"] = json!(received.to_string());
    f.paykit
        .set_marketplace_status(active.invoice, mismatched_usdt_status(&active, leg));
    poll_now(&f.app, at(1)).await;
    let (state, _, _, _, reason) = payment_row(&f.app.pool, &order_id).await;
    assert_eq!(
        (state.as_str(), reason.as_deref()),
        ("manual_review", Some("amount_mismatch"))
    );
    let revision = facts(&f.app.pool, &order_id).await.revision;
    let (status, body) = execute(
        &f.app,
        &f.buyer.token,
        &order_command(
            "refund.confirm_destination",
            &order_id,
            revision,
            json!({ "address": "0xd8da6bf26964af9d7eed9e03e53415d37aa96045" }),
            command_number,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "address confirmed: {body}");
    let (status, body) = resolve_call(
        &f.app,
        &f.seller.token,
        &order_id,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "abandoned", "reason": "returning it from my wallet" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "abandoned: {body}");
    assert_eq!(facts(&f.app.pool, &order_id).await.state, "cancelled");
    order_id
}

async fn record_refund(
    f: &Fixture,
    order_id: &str,
    amount_minor: u64,
    transaction_id: &str,
    command_number: u64,
) -> (StatusCode, Value) {
    let revision = facts(&f.app.pool, order_id).await.revision;
    execute(
        &f.app,
        &f.seller.token,
        &order_command(
            "refund.record_external",
            order_id,
            revision,
            json!({ "amount_minor": amount_minor, "transaction_id": transaction_id }),
            command_number,
        ),
    )
    .await
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_underpaid_usdt_refund_is_capped_at_what_arrived_not_the_total(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    // One USDT short of the 137.00 quote.
    let order_id = abandoned_mismatched_usdt_order(&f, TOTAL_USDT_UNITS - 1_000_000, 51).await;
    let received_cents = TOTAL_CENTS - 100;
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(
        view["payment_amount_minor"],
        json!(TOTAL_USDT_UNITS - 1_000_000)
    );

    let hash = format!("0x{}", "a1b2".repeat(16));
    let (status, body) = record_refund(&f, &order_id, TOTAL_CENTS, &hash, 52).await;
    assert_eq!(status, StatusCode::CONFLICT, "more than arrived: {body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"), "{body}");
    assert_eq!(facts(&pool, &order_id).await.state, "cancelled");

    let (status, body) = record_refund(&f, &order_id, received_cents, &hash, 53).await;
    assert_eq!(status, StatusCode::OK, "what arrived: {body}");
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(view["state"], json!("refunded_external"));
    assert_eq!(
        view["external_refund"]["amount_minor"],
        json!(received_cents)
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_overpaid_usdt_refund_may_return_the_excess(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    // One USDT over the 137.00 quote.
    let order_id = abandoned_mismatched_usdt_order(&f, TOTAL_USDT_UNITS + 1_000_000, 61).await;
    let received_cents = TOTAL_CENTS + 100;

    let hash = format!("0x{}", "c3d4".repeat(16));
    let (status, body) = record_refund(&f, &order_id, received_cents + 1, &hash, 62).await;
    assert_eq!(status, StatusCode::CONFLICT, "more than arrived: {body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"), "{body}");

    let (status, body) = record_refund(&f, &order_id, received_cents, &hash, 63).await;
    assert_eq!(status, StatusCode::OK, "the whole amount received: {body}");
    let view = read_order(&f, &f.seller.token, &order_id).await;
    assert_eq!(view["state"], json!("refunded_external"));
    assert_eq!(
        view["external_refund"]["amount_minor"],
        json!(received_cents)
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_overpaid_usdt_review_resolved_as_refunded_records_what_arrived(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    let mut leg = usdt_leg(1, false, true, false);
    leg["observed_amount"] = json!((TOTAL_USDT_UNITS + 1_000_000).to_string());
    f.paykit
        .set_marketplace_status(active.invoice, mismatched_usdt_status(&active, leg));
    poll_now(&f.app, at(1)).await;
    let revision = facts(&pool, &order_id).await.revision;
    let (status, body) = execute(
        &f.app,
        &f.buyer.token,
        &order_command(
            "refund.confirm_destination",
            &order_id,
            revision,
            json!({ "address": "0xd8da6bf26964af9d7eed9e03e53415d37aa96045" }),
            81,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = resolve_call(
        &f.app,
        &f.seller.token,
        &order_id,
        Some(Uuid::new_v4()),
        &json!({
            "outcome": "refunded",
            "external_refund_reference": format!("0x{}", "0a1b".repeat(16)),
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(view["state"], json!("refunded_external"));
    assert_eq!(
        view["external_refund"]["amount_minor"],
        json!(TOTAL_CENTS + 100)
    );
}

/// A USD order whose USDT transfer carried `dust` millionths, less than one
/// cent: the refunded resolution has no cent to record and refuses with
/// `refund_amount_unrecordable`, leaving the review open.
async fn a_usdt_review_refund_of_dust_is_unrecordable(pool: PgPool, dust: u64) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    let mut leg = usdt_leg(1, false, true, false);
    leg["observed_amount"] = json!(dust.to_string());
    f.paykit
        .set_marketplace_status(active.invoice, mismatched_usdt_status(&active, leg));
    poll_now(&f.app, at(1)).await;
    assert_eq!(payment_row(&pool, &order_id).await.0, "manual_review");
    let before = facts(&pool, &order_id).await;
    assert_eq!(before.payment_asset.as_deref(), Some("USDT"));
    let (status, body) = execute(
        &f.app,
        &f.buyer.token,
        &order_command(
            "refund.confirm_destination",
            &order_id,
            before.revision,
            json!({ "address": "0xd8da6bf26964af9d7eed9e03e53415d37aa96045" }),
            91,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let revision = facts(&pool, &order_id).await.revision;
    let (status, body) = resolve_call(
        &f.app,
        &f.seller.token,
        &order_id,
        Some(Uuid::new_v4()),
        &json!({
            "outcome": "refunded",
            "external_refund_reference": format!("0x{}", "d0d0".repeat(16)),
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(
        body["error"]["reason"],
        json!("refund_amount_unrecordable"),
        "{body}"
    );
    assert_eq!(payment_row(&pool, &order_id).await.0, "manual_review");
    let after = facts(&pool, &order_id).await;
    assert_eq!(after.revision, revision, "the order is untouched");
    let view = read_order(&f, &f.seller.token, &order_id).await;
    assert_eq!(view["external_refund"], Value::Null);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_usdt_review_refund_of_one_millionth_is_unrecordable(pool: PgPool) {
    a_usdt_review_refund_of_dust_is_unrecordable(pool, 1).await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_usdt_review_refund_just_short_of_a_cent_is_unrecordable(pool: PgPool) {
    a_usdt_review_refund_of_dust_is_unrecordable(pool, 9_999).await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_recorded_refund_of_usdt_dust_is_refused_with_a_typed_error(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    // 0.009999 USDT arrived: the cap is 0 cents, so no record fits.
    let order_id = abandoned_mismatched_usdt_order(&f, 9_999, 95).await;
    let hash = format!("0x{}", "d1d1".repeat(16));
    let (status, body) = record_refund(&f, &order_id, 1, &hash, 96).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"), "{body}");
    assert_eq!(facts(&pool, &order_id).await.state, "cancelled");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_usdt_amount_between_two_cents_caps_the_refund_at_the_lower_cent(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    // 138.009999 USDT: 138.00 is what can be recorded in cents.
    let order_id = abandoned_mismatched_usdt_order(&f, TOTAL_USDT_UNITS + 1_009_999, 71).await;
    let hash = format!("0x{}", "e5f6".repeat(16));
    let (status, body) = record_refund(&f, &order_id, TOTAL_CENTS + 101, &hash, 72).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    let (status, body) = record_refund(&f, &order_id, TOTAL_CENTS + 100, &hash, 73).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn usdt_finality_that_stays_pending_for_seven_days_goes_to_an_operator(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("pending")
    );
    let status_reads = || {
        f.paykit
            .calls()
            .iter()
            .filter(|call| call.path == "/marketplace/payment-requests/status")
            .count()
    };
    let day = |days: i64| Utc::now() + Duration::days(days);

    // Inside the bound it keeps polling and nothing is escalated.
    let before = status_reads();
    poll_now(&f.app, day(6)).await;
    assert!(status_reads() > before, "still polled on day 6");
    assert!(
        marketplace_service::paykit_attempts::list_needs_review(&pool)
            .await
            .expect("queue")
            .is_empty()
    );

    // Past it, one durable operator row is written and polling stops.
    poll_now(&f.app, day(8)).await;
    let queue = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue");
    assert_eq!(queue.len(), 1);
    assert_eq!(queue[0].order_id, uuid(&order_id));
    assert_eq!(queue[0].review_reason, "detected_unconfirmed");
    let after = status_reads();
    poll_now(&f.app, day(9)).await;
    poll_now(&f.app, day(10)).await;
    assert_eq!(status_reads(), after, "no longer polled after the bound");
    assert_eq!(
        marketplace_service::paykit_attempts::list_needs_review(&pool)
            .await
            .expect("queue")
            .len(),
        1,
        "escalated once"
    );
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.state, "paid", "the order stays paid");
    assert_eq!(stored.payment_finality.as_deref(), Some("pending"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn usdt_finality_that_stays_reverted_for_seven_days_goes_to_an_operator(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    // The transfer is reorganised away on day 1 and never returns.
    f.paykit.set_marketplace_status(
        active.invoice,
        nothing_observed(active.invoice, active.deadline),
    );
    poll_now(&f.app, at(2)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("reverted")
    );
    let status_reads = || {
        f.paykit
            .calls()
            .iter()
            .filter(|call| call.path == "/marketplace/payment-requests/status")
            .count()
    };
    let day = |days: i64| Utc::now() + Duration::days(days);

    let before = status_reads();
    poll_now(&f.app, day(6)).await;
    assert!(status_reads() > before, "still polled on day 6");
    assert!(
        marketplace_service::paykit_attempts::list_needs_review(&pool)
            .await
            .expect("queue")
            .is_empty()
    );

    poll_now(&f.app, day(8)).await;
    let queue = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue");
    assert_eq!(queue.len(), 1, "a reverted payment is not left silent");
    assert_eq!(queue[0].order_id, uuid(&order_id));
    assert_eq!(queue[0].review_reason, "detected_unconfirmed");
    assert_eq!(
        queue[0].observation.as_ref().expect("observation")["status"],
        json!("usdt_finality_reverted")
    );
    let after = status_reads();
    poll_now(&f.app, day(9)).await;
    poll_now(&f.app, day(10)).await;
    assert_eq!(status_reads(), after, "no longer polled after the bound");
    assert_eq!(
        marketplace_service::paykit_attempts::list_needs_review(&pool)
            .await
            .expect("queue")
            .len(),
        1,
        "escalated once"
    );
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.state, "paid", "the order stays paid");
    assert_eq!(stored.payment_finality.as_deref(), Some("reverted"));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_reappearing_usdt_transfer_restarts_the_finality_clock(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    let included = usdt_status(
        active.invoice,
        active.deadline,
        usdt_leg(1, true, true, false),
    );
    let gone = nothing_observed(active.invoice, active.deadline);
    let day = |days: i64| Utc::now() + Duration::days(days);
    f.paykit
        .set_marketplace_status(active.invoice, included.clone());
    poll_now(&f.app, day(0)).await;
    f.paykit.set_marketplace_status(active.invoice, gone);
    poll_now(&f.app, day(1)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("reverted")
    );
    // It comes back on day 5: pending again, with a new clock.
    f.paykit.set_marketplace_status(active.invoice, included);
    poll_now(&f.app, day(5)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("pending")
    );
    poll_now(&f.app, day(9)).await;
    assert!(
        marketplace_service::paykit_attempts::list_needs_review(&pool)
            .await
            .expect("queue")
            .is_empty(),
        "eight days after the first inclusion but four after the return"
    );
    poll_now(&f.app, day(13)).await;
    let queue = marketplace_service::paykit_attempts::list_needs_review(&pool)
        .await
        .expect("queue");
    assert_eq!(queue.len(), 1);
    assert_eq!(
        queue[0].observation.as_ref().expect("observation")["status"],
        json!("usdt_finality_pending")
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_escalation_that_cannot_be_recorded_is_alerted_every_pass(pool: PgPool) {
    let (logs, _guard) = LogBuffer::capture();
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    // An order without complete request terms: the review row cannot be
    // written (`record_released_attempt` needs a satoshi total or an amount).
    sqlx::query(
        "UPDATE orders SET paykit_total_sats = NULL, paykit_amount_minor = NULL, \
         paykit_accepted_assets = NULL, paykit_payment_amounts = NULL WHERE id = $1",
    )
    .bind(uuid(&order_id))
    .execute(&pool)
    .await
    .expect("strip the terms");
    let day = |days: i64| Utc::now() + Duration::days(days);
    poll_now(&f.app, day(8)).await;
    poll_now(&f.app, day(9)).await;
    let text = logs.text();
    assert_eq!(
        text.matches("usdt_finality_escalation_not_recorded")
            .count(),
        2,
        "one ALERT per pass, never a silent no-op:\n{text}"
    );
    assert!(
        marketplace_service::paykit_attempts::list_needs_review(&pool)
            .await
            .expect("queue")
            .is_empty()
    );
    assert_eq!(facts(&pool, &order_id).await.state, "paid");
}

/// A payment of less than the order's Bitcoin is the seller's to decide about
/// once a block has it, also after the payment window, once.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_short_bitcoin_payment_mined_after_the_deadline_waits_for_the_seller(pool: PgPool) {
    for case in [
        "first seen in a block",
        "seen before the deadline",
        "beside late USDT",
        "beside short USDT",
        "beside USDT not credited",
        "expired order",
        "cancelled order",
        "released request",
    ] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let mut active = active_order(&f).await;
        let order_id = active.order.order_id.clone();
        let mut report = short_bitcoin_mined_late(&active);
        match case {
            "seen before the deadline" => {
                let mut seen = report.clone();
                seen["payment_state"] = json!("detected");
                seen["bitcoin"]["confirmations"] = json!(0);
                f.paykit.set_marketplace_status(active.invoice, seen);
                poll_now(&f.app, at(1)).await;
                let (payment, _) = payment_and_reason(&pool, &order_id).await;
                assert_eq!(payment, "awaiting_entitlement", "{case}: in no block");
            }
            "beside late USDT" => report["usdt_arbitrum"] = usdt_leg(1, true, false, false),
            "beside short USDT" => report["usdt_arbitrum"] = usdt_leg(1, false, false, false),
            "beside USDT not credited" => {
                report["usdt_arbitrum"] = not_credited_leg("request_ended", false);
            }
            "expired order" => {
                expire_due_payment_windows(&f.app.state, active.deadline + Duration::minutes(2))
                    .await
                    .expect("expiry runs");
                assert_eq!(facts(&pool, &order_id).await.state, "cancelled", "{case}");
            }
            "cancelled order" => {
                let cancel = order_command(
                    "order.cancel_request",
                    &order_id,
                    facts(&pool, &order_id).await.revision,
                    json!({ "reason": "Changed mind" }),
                    9_001,
                );
                let (status, body) = execute(&f.app, &f.buyer.token, &cancel).await;
                assert_eq!(status, StatusCode::OK, "{case}: {body}");
                assert_eq!(facts(&pool, &order_id).await.state, "cancelled", "{case}");
            }
            "released request" => {
                let released = active.invoice;
                assert_eq!(refuse(&f, &active, at(1)).await, 1, "{case}");
                let second = bind_again(&f, active.order).await;
                let quiet = nothing_observed(second.invoice, second.deadline);
                f.paykit.set_marketplace_status(second.invoice, quiet);
                active = second;
                report["request_state"] = json!("rejected");
                active.invoice = released;
            }
            _ => {}
        }
        let notices = review_notices(&f).await;
        f.paykit.set_marketplace_status(active.invoice, report);
        for poll in 2..5 {
            poll_now(&f.app, at(20 * poll)).await;
        }
        let (payment, reason) = payment_and_reason(&pool, &order_id).await;
        assert_eq!(payment, "manual_review", "{case}");
        // Beside a USDT transfer that isn't final the order is the transfer's,
        // and the Bitcoin an operator's.
        if case.starts_with("beside") {
            assert_eq!(with_operator(&pool, &order_id).await, [BTC_TXID], "{case}");
        }
        match case {
            "expired order" | "cancelled order" => {}
            "beside late USDT" | "beside USDT not credited" => {
                assert_eq!(reason.as_deref(), Some("late_settlement"), "{case}");
            }
            _ => assert_eq!(reason.as_deref(), Some("amount_mismatch"), "{case}"),
        }
        assert_eq!(review_notices(&f).await, notices + 1, "{case}");
        assert_eq!(receipts(&pool, &order_id).await, 0, "{case}");

        if !case.starts_with("beside") {
            let observed: Option<i64> =
                sqlx::query_scalar("SELECT paykit_observed_sats FROM orders WHERE id = $1")
                    .bind(uuid(&order_id))
                    .fetch_one(&pool)
                    .await
                    .expect("order row");
            assert_eq!(observed, Some(quoted_sats() as i64 - 1_000), "{case}");
        }

        // What the seller decided stands.
        if case == "first seen in a block" {
            let refund = json!({
                "outcome": "refunded",
                "external_refund_reference": "ef".repeat(32),
            });
            let key = Some(Uuid::new_v4());
            let (status, body) =
                resolve_call(&f.app, &f.seller.token, &order_id, key, &refund).await;
            assert_eq!(status, StatusCode::OK, "{body}");
            let decided = payment_and_reason(&pool, &order_id).await;
            poll_now(&f.app, at(200)).await;
            assert_eq!(payment_and_reason(&pool, &order_id).await, decided);
            assert_eq!(review_notices(&f).await, notices + 1);
        }
    }
}

/// Less Bitcoin than asked for, in no block, is not money yet.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_short_bitcoin_payment_in_no_block_after_the_deadline_is_not_reviewed(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let mut report = short_bitcoin_mined_late(&active);
    report["bitcoin"]["confirmations"] = json!(0);
    f.paykit.set_marketplace_status(active.invoice, report);
    poll_now(&f.app, at(1)).await;
    let (payment, reason) = payment_and_reason(&pool, &active.order.order_id).await;
    assert_eq!(
        (payment.as_str(), reason.as_deref()),
        ("awaiting_entitlement", None)
    );
}

/// Less Bitcoin than asked for, in a block once the payment window is over.
fn short_bitcoin_mined_late(active: &Active) -> Value {
    let mut report = status_body(
        active.invoice,
        active.deadline,
        StatusSpec {
            payment_state: "expired",
            bitcoin: Some(bitcoin_leg(1, false)),
            usdt: None,
            paid_asset: None,
        },
    );
    report["bitcoin"]["paid_on_time"] = json!(false);
    report["bitcoin"]["observed_sats"] = json!(quoted_sats() - 1_000);
    report
}

/// An order paid with USDT that is not final, with Bitcoin beside it or not.
async fn paid_with_unfinal_usdt(f: &Fixture) -> Active {
    let active = active_order(f).await;
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    active
}

/// Reports Bitcoin beside the USDT that paid the order.
async fn report_second_payment(f: &Fixture, active: &Active) {
    let leg = usdt_leg(1, true, true, false);
    f.paykit
        .set_marketplace_status(active.invoice, bitcoin_beside(active, Some(leg), "USDT"));
    poll_now(&f.app, at(2)).await;
}

async fn escalate_after(f: &Fixture, days: i64) -> u64 {
    escalate_stale_usdt_finality(&f.app.pool, Utc::now() + Duration::days(days))
        .await
        .expect("escalation runs")
}

async fn review_queue(f: &Fixture) -> Vec<NeedsReview> {
    list_needs_review(&f.app.pool).await.expect("queue")
}

async fn close_review(
    f: &Fixture,
    active: &Active,
    outcome: ReviewOutcome,
) -> anyhow::Result<bool> {
    resolve_needs_review(
        &f.app.pool,
        listed_entry(&f.app.pool, uuid(&active.order.order_id), active.invoice).await,
        outcome,
        "checked",
        "operator",
        Utc::now(),
    )
    .await
}

async fn cancel_for_usdt_refund(f: &Fixture, active: &Active) {
    let order_id = &active.order.order_id;
    let (status, body) = confirm_refund_address(f, order_id, 41).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    cancel_order(f, active).await;
    let revision = facts(&f.app.pool, order_id).await.revision;
    let (status, body) = execute(
        &f.app,
        &f.seller.token,
        &order_command("order.cancel_approve", order_id, revision, json!({}), 42),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn seller_can_record_the_refund_that_closed_the_usdt_finality_review(pool: PgPool) {
    refund_order_and_close_finality(pool, true).await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn operator_can_close_the_usdt_finality_review_with_the_sellers_refund(pool: PgPool) {
    refund_order_and_close_finality(pool, false).await;
}

async fn refund_order_and_close_finality(pool: PgPool, operator_first: bool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = paid_with_unfinal_usdt(&f).await;
    let order_id = &active.order.order_id;
    assert_eq!(escalate_after(&f, 8).await, 1);
    cancel_for_usdt_refund(&f, &active).await;
    let hash = new_refund_hash();
    let seller = async {
        let (status, body) = record_refund(&f, order_id, TOTAL_CENTS, &hash, 43).await;
        assert_eq!(status, StatusCode::OK, "{body}");
    };
    let operator = async {
        assert!(resolve_needs_review(
            &pool,
            listed_entry(&pool, uuid(order_id), active.invoice).await,
            ReviewOutcome::Refunded,
            &hash,
            "operator",
            Utc::now(),
        )
        .await
        .expect("closes the finality review"));
    };
    if operator_first {
        operator.await;
        seller.await;
    } else {
        seller.await;
        operator.await;
    }
    let order = read_order(&f, &f.seller.token, order_id).await;
    assert_eq!(order["state"], "refunded_external");
    assert_eq!(order["external_refund"]["transaction_id"], hash);
    let entries = released_requests(&pool, order_id).await;
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["state"], "resolved");
    assert_eq!(entries[0]["resolution_outcome"], "refunded");
    assert_eq!(entries[0]["resolution_note"], hash);
}

/// The entry of a second payment keeps what it holds and names the missing
/// finality. Closing it leaves the finality to check.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn usdt_finality_beside_a_second_payment_still_goes_to_an_operator(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = paid_with_unfinal_usdt(&f).await;
    report_second_payment(&f, &active).await;
    poll_now(&f.app, Utc::now() + Duration::days(8)).await;
    let queue = review_queue(&f).await;
    assert_eq!(queue.len(), 1);
    assert_eq!(queue[0].review_reason, "payment_settled");
    let entry = queue[0].observation.clone().expect("observation");
    assert_eq!(
        entry["finality_overdue"]["status"],
        json!("usdt_finality_pending")
    );
    assert_eq!(entry["observation"]["txid"], json!(BTC_TXID));
    assert_eq!(escalate_after(&f, 9).await, 0, "reported once");
    assert_eq!(review_queue(&f).await[0].observation, Some(entry));
    close_review(&f, &active, ReviewOutcome::Dismissed)
        .await
        .expect_err("confirmed money closes only as refunded");

    operator_refunds(&pool, &active.order.order_id).await;
    assert_eq!(escalate_after(&f, 9).await, 1);
    assert_finality_entry_over_refund(&review_queue(&f).await);
    assert!(close_review(&f, &active, ReviewOutcome::Dismissed)
        .await
        .expect("finality alone can be dismissed"));
    assert_eq!(escalate_after(&f, 10).await, 0);
    assert!(review_queue(&f).await.is_empty());
    let stored = facts(&pool, &active.order.order_id).await;
    let (status, body) = execute(
        &f.app,
        &f.seller.token,
        &ship(&active.order.order_id, stored.revision, 3),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("payment_not_final"));

    // This earlier refund belongs to the second payment even though its entry
    // also reported overdue finality on the order's own transfer.
    let order_id = &active.order.order_id;
    let entries = released_requests(&pool, order_id).await;
    let hash = entries[0]["observation"]["held_before"]["resolution_note"]
        .as_str()
        .expect("refund of the second payment");
    cancel_for_usdt_refund(&f, &active).await;
    let (status, body) = record_refund(&f, order_id, TOTAL_CENTS, hash, 43).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(
        body["error"]["reason"],
        "refund_transaction_already_recorded"
    );
}

/// The finality entry of an order whose second payment was refunded before.
fn assert_finality_entry_over_refund(queue: &[NeedsReview]) {
    assert_eq!(queue.len(), 1);
    assert_eq!(queue[0].review_reason, "detected_unconfirmed");
    let entry = queue[0].observation.as_ref().expect("observation");
    assert_eq!(entry["status"], json!("usdt_finality_pending"));
    let before = &entry["held_before"];
    assert_eq!(before["review_reason"], json!("payment_settled"));
    assert_eq!(before["resolution_outcome"], json!("refunded"));
    assert_eq!(
        before["observation"]["observation"]["txid"],
        json!(BTC_TXID)
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn usdt_finality_after_a_resolved_second_payment_goes_to_an_operator(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = paid_with_unfinal_usdt(&f).await;
    report_second_payment(&f, &active).await;
    assert!(close_review(&f, &active, ReviewOutcome::Refunded)
        .await
        .expect("resolves"));
    assert_eq!(escalate_after(&f, 8).await, 1);
    assert_finality_entry_over_refund(&review_queue(&f).await);
    assert_eq!(escalate_after(&f, 9).await, 0);
    // The refunded payment is still on record, so it isn't held again.
    let entry = review_queue(&f).await[0].observation.clone();
    poll_now(&f.app, at(3)).await;
    assert_eq!(review_queue(&f).await[0].observation, entry);
}

/// The other way round: the finality entry comes first and stays with the
/// request. Only an entry about the finality alone settles it.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_second_payment_after_the_finality_entry_reports_neither_twice(pool: PgPool) {
    for dismissed_before in [false, true] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let active = paid_with_unfinal_usdt(&f).await;
        assert_eq!(escalate_after(&f, 8).await, 1);
        if dismissed_before {
            assert!(close_review(&f, &active, ReviewOutcome::Dismissed)
                .await
                .expect("resolves"));
        }
        report_second_payment(&f, &active).await;
        let queue = review_queue(&f).await;
        let entry = queue
            .iter()
            .find(|entry| entry.order_id == uuid(&active.order.order_id))
            .expect("the request's entry");
        assert_eq!(entry.review_reason, "payment_settled");
        let details = entry.observation.as_ref().expect("observation");
        assert_eq!(
            details["held_before"]["observation"]["status"],
            json!("usdt_finality_pending")
        );
        assert_eq!(escalate_after(&f, 9).await, 0);
        assert!(close_review(&f, &active, ReviewOutcome::Refunded)
            .await
            .expect("resolves"));
        let again = u64::from(!dismissed_before);
        assert_eq!(
            escalate_after(&f, 9).await,
            again,
            "dismissed before: {dismissed_before}"
        );
        assert_eq!(escalate_after(&f, 10).await, 0);
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn usdt_finality_beside_a_watched_entry_goes_to_an_operator(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = paid_with_unfinal_usdt(&f).await;
    record_released_request(&pool, &active.order.order_id, "watching").await;
    assert_eq!(escalate_after(&f, 8).await, 1);
    let queue = review_queue(&f).await;
    assert_eq!(queue.len(), 1);
    assert_eq!(queue[0].review_reason, "detected_unconfirmed");
    assert_eq!(escalate_after(&f, 9).await, 0);
}

// ---------------------------------------------------------------------------
// Money path: concurrent polls of one order
// ---------------------------------------------------------------------------

/// Two polls of one order overlap (the first is held at the status call
/// until the second one's request arrives, with no timing involved) and
/// apply different observations. Whatever the interleaving, the order settles
/// exactly once or goes to review exactly once, never both, never twice.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn concurrent_polls_settle_or_review_an_order_exactly_once(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    for round in 0..4_i64 {
        let active = active_order(&f).await;
        let order_id = active.order.order_id.clone();
        let usdt_only = usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        );
        let both = status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: Some(usdt_leg(1, true, true, false)),
                paid_asset: Some("USDT"),
            },
        );
        let (first, second) = if round % 2 == 0 {
            (usdt_only.clone(), both.clone())
        } else {
            (both.clone(), usdt_only.clone())
        };
        f.paykit.set_marketplace_status(active.invoice, first);
        f.paykit.rendezvous_marketplace_status(active.invoice, 2);
        let state = f.app.state.clone();
        let started = tokio::spawn(async move {
            let client = state
                .payments
                .as_ref()
                .and_then(|payments| payments.paykit.as_ref())
                .expect("client");
            marketplace_service::workers::verify_due_paykit_payments(
                &state,
                client,
                at(10 * (round + 1)),
            )
            .await
            .expect("first poll")
        });
        // The first poll has claimed the order and its request waits at the
        // barrier holding the first body; only now does the second body go
        // up, and the second poll's request releases both answers together.
        f.paykit
            .wait_for_marketplace_status_requests(active.invoice, 1)
            .await;
        f.paykit.set_marketplace_status(active.invoice, second);
        let second_poll = poll_now(&f.app, at(10 * (round + 1) + 5)).await;
        let first_poll = started.await.expect("first poll joins");
        // Orders settled in earlier rounds are polled too (finality and
        // second-rail watch), so the count only proves something moved.
        assert!(
            first_poll + second_poll >= 1,
            "round {round}: the order moved ({first_poll}, {second_poll})"
        );
        let status_reads = f
            .paykit
            .calls()
            .iter()
            .filter(|call| {
                call.path == "/marketplace/payment-requests/status"
                    && call.body["invoice_id"] == json!(active.invoice)
            })
            .count();
        assert_eq!(status_reads, 2, "round {round}: both polls read the status");

        let stored = facts(&pool, &order_id).await;
        let payment = payment_row(&pool, &order_id).await;
        let receipts = count(
            &pool,
            "SELECT COUNT(*) FROM receipts WHERE order_id = $1",
            &order_id,
        )
        .await;
        let reviews = count(
            &pool,
            "SELECT COUNT(*) FROM events WHERE aggregate_id LIKE 'payment:%' \
             AND command_id = $1 AND kind = 'payment.manual_review'",
            &order_id,
        )
        .await;
        let confirmed = count(
            &pool,
            "SELECT COUNT(*) FROM events e JOIN payments p \
             ON e.aggregate_id = 'payment:' || p.id::text \
             WHERE p.order_id = $1 AND e.kind = 'payment.confirmed'",
            &order_id,
        )
        .await;
        match payment.0.as_str() {
            "confirmed" => {
                assert_eq!(stored.state, "paid", "round {round}");
                assert_eq!(receipts, 1, "round {round}: one receipt");
                assert_eq!((confirmed, reviews), (1, 0), "round {round}");
                assert_eq!(
                    stored.payment_asset.as_deref(),
                    Some("USDT"),
                    "round {round}"
                );
                assert_eq!(stored.payment_finality.as_deref(), Some("pending"));
            }
            "manual_review" => {
                assert_eq!(stored.state, "pending_payment", "round {round}");
                assert_eq!(receipts, 0, "round {round}: nothing settled");
                assert_eq!((confirmed, reviews), (0, 1), "round {round}: one review");
            }
            other => panic!("round {round}: payment ended {other}"),
        }
        assert_eq!(
            count(
                &pool,
                "SELECT COUNT(*) FROM events WHERE aggregate_id = 'order:' || $1::text \
                 AND kind = 'payment.finality_changed'",
                &order_id
            )
            .await,
            i64::from(stored.payment_asset.as_deref() == Some("USDT")),
            "round {round}: finality recorded once, only for a USDT rail"
        );
    }
}

// ---------------------------------------------------------------------------
// PayPal is untouched
// ---------------------------------------------------------------------------

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn paypal_checkout_and_ipn_settlement_are_untouched_on_the_multi_asset_deployment(
    pool: PgPool,
) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let order = checkout_usd(&f).await;
    let total = bind_paypal_method(&f.app, &f.seller, &f.buyer, &order.order_id).await;
    let view = read_order(&f, &f.buyer.token, &order.order_id).await;
    assert_eq!(view["payment_method"], json!("paypal"));
    assert!(view["fiat_checkout_url"].as_str().is_some(), "{view}");
    for key in [
        "accepted_assets",
        "payment_amounts",
        "payment_asset",
        "payment_finality",
    ] {
        assert!(view.get(key).is_none(), "{key} on a PayPal order: {view}");
    }
    assert_eq!(
        f.paykit
            .calls()
            .iter()
            .filter(|call| call.path.starts_with("/marketplace/payment-requests"))
            .count(),
        0,
        "PayPal never reaches Paykit"
    );

    assert_eq!(
        post_completed_ipn(&f.app, &order.order_id, "TXN-PK1-1", total).await,
        StatusCode::OK
    );
    let view = read_order(&f, &f.buyer.token, &order.order_id).await;
    assert_eq!(view["state"], json!("paid"));
    assert_eq!(view["fiat_verification"], json!("gateway-notified"));
    for key in ["accepted_assets", "payment_asset", "payment_finality"] {
        assert!(
            view.get(key).is_none(),
            "{key} on a paid PayPal order: {view}"
        );
    }
    // The worker never polls a PayPal order, and a PayPal order ships at once.
    assert_eq!(poll_now(&f.app, at(1)).await, 0);
    let stored = facts(&pool, &order.order_id).await;
    let (status, body) = execute(
        &f.app,
        &f.seller.token,
        &ship(&order.order_id, stored.revision, 7),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "PayPal ships without finality: {body}"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_voided_paykit_bind_leaves_nothing_on_a_later_paypal_bind(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let order = checkout_usd(&f).await;
    let (status, body) = bind(&f, &order.order_id, "paykit").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    f.paykit.fail_commands_with(409, "invoice_finalized");
    drain(&f).await;
    f.paykit.clear_command_failure();
    assert_eq!(facts(&pool, &order.order_id).await.payment_method, None);

    bind_paypal_method(&f.app, &f.seller, &f.buyer, &order.order_id).await;
    let view = read_order(&f, &f.buyer.token, &order.order_id).await;
    assert_eq!(view["payment_method"], json!("paypal"));
    for key in ["accepted_assets", "payment_amounts", "payment_finality"] {
        assert!(view.get(key).is_none(), "{key} survived the rebind: {view}");
    }
    let leftovers: (
        Option<i64>,
        Option<Vec<String>>,
        Option<Value>,
        Option<String>,
    ) = sqlx::query_as(
        "SELECT paykit_amount_minor, paykit_accepted_assets, paykit_payment_amounts, \
             paykit_asset FROM orders WHERE id = $1",
    )
    .bind(uuid(&order.order_id))
    .fetch_one(&pool)
    .await
    .expect("order row");
    assert_eq!(leftovers, (None, None, None, None));
}

// ---------------------------------------------------------------------------
// Seller-confirmed payment (PAYMENT_CONFIRMATION=seller)
// ---------------------------------------------------------------------------

async fn seller_fixture(pool: PgPool) -> Fixture {
    fixture_confirmed_by(pool, Setup::both(), PaymentConfirmation::Seller).await
}

async fn stored_confirmation(pool: &PgPool, order_id: &str) -> Option<String> {
    sqlx::query_scalar("SELECT payment_confirmation FROM orders WHERE id = $1")
        .bind(uuid(order_id))
        .fetch_one(pool)
        .await
        .expect("order row")
}

async fn confirm(f: &Fixture, token: &str, order_id: &str) -> (StatusCode, Value) {
    common::paykit_review::confirm_call(&f.app, token, order_id, &json!({})).await
}

async fn payment_confirmed_events(pool: &PgPool, order_id: &str) -> i64 {
    count(
        pool,
        "SELECT COUNT(*) FROM events e JOIN payments p ON e.aggregate_id = 'payment:' || p.id::text \
         WHERE p.order_id = $1 AND e.kind = 'payment.confirmed'",
        order_id,
    )
    .await
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn who_marks_the_order_paid_freezes_at_the_bind(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    assert_eq!(
        stored_confirmation(&pool, &active.order.order_id)
            .await
            .as_deref(),
        Some("seller")
    );
    let view = read_order(&f, &f.buyer.token, &active.order.order_id).await;
    assert_eq!(view["payment_confirmation"], json!("seller"));
    let (status, health) = send(f.app.router.clone(), "GET", "/health", None, &Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(health["payment_confirmation"], json!("seller"));

    let g = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&g).await;
    assert_eq!(
        stored_confirmation(&pool, &active.order.order_id)
            .await
            .as_deref(),
        Some("automatic")
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn seller_confirmed_usdt_waits_for_the_seller_while_finality_is_tracked(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    assert_eq!(poll_now(&f.app, at(1)).await, 1);
    let stored = facts(&pool, &order_id).await;
    assert_eq!(
        stored.state, "pending_payment",
        "the transfer alone pays nothing"
    );
    assert_eq!(
        stored.paykit_request_state.as_deref(),
        Some("awaiting_seller_confirmation")
    );
    assert_eq!(stored.payment_asset.as_deref(), Some("USDT"));
    assert_eq!(stored.payment_finality.as_deref(), Some("pending"));
    assert_eq!(
        payment_row(&pool, &order_id).await.0,
        "awaiting_entitlement"
    );
    assert_eq!(payment_confirmed_events(&pool, &order_id).await, 0);
    let seen = delivered_notifications(&f.app, &f.seller.token, "usdt_payment_seen").await;
    assert_eq!(seen.len(), 1, "the seller is told the transfer arrived");
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(view["next_actor"], json!("seller"));

    // Finality moves while the seller decides; the order still waits.
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(220, true, true, true),
        ),
    );
    poll_now(&f.app, at(2)).await;
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.payment_finality.as_deref(), Some("final"));
    assert_eq!(stored.state, "pending_payment");

    // Only the listing's seller may attest it.
    let (status, _) = confirm(&f, &f.buyer.token, &order_id).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, body) = confirm(&f, &f.seller.token, &order_id).await;
    assert_eq!(status, StatusCode::OK, "seller confirms: {body}");
    assert_eq!(body["order"]["state"], json!("paid"));
    assert_eq!(payment_confirmed_events(&pool, &order_id).await, 1);
    let receipt: (String, i64, i32) =
        sqlx::query_as("SELECT currency, total_minor, exponent FROM receipts WHERE order_id = $1")
            .bind(uuid(&order_id))
            .fetch_one(&pool)
            .await
            .expect("receipt");
    assert_eq!(
        (receipt.0.as_str(), receipt.1, receipt.2),
        ("USDT", TOTAL_USDT_UNITS as i64, 6),
        "the receipt follows the rail recorded at entry"
    );
    let stored = facts(&pool, &order_id).await;
    let (status, body) = execute(
        &f.app,
        &f.seller.token,
        &ship(&order_id, stored.revision, 31),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "a final transfer ships: {body}");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_seller_confirmed_usdt_transfer_that_disappears_is_marked_and_reverted(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(2, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    f.paykit.set_marketplace_status(
        active.invoice,
        nothing_observed(active.invoice, active.deadline),
    );
    poll_now(&f.app, at(2)).await;
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.payment_finality.as_deref(), Some("reverted"));
    assert_eq!(
        stored.paykit_request_state.as_deref(),
        Some("awaiting_seller_confirmation"),
        "the order neither advances nor silently reverts"
    );
    let disappeared: Option<bool> = sqlx::query_scalar(
        "SELECT (paykit_observation->>'disappeared')::boolean FROM orders WHERE id = $1",
    )
    .bind(uuid(&order_id))
    .fetch_one(&pool)
    .await
    .expect("observation");
    assert_eq!(disappeared, Some(true));

    // The transfer comes back: pending again, still waiting for the seller.
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(3, true, true, false),
        ),
    );
    poll_now(&f.app, at(3)).await;
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.payment_finality.as_deref(), Some("pending"));
    assert_eq!(stored.state, "pending_payment");
}

async fn stored_observation(pool: &PgPool, order_id: &str) -> Value {
    sqlx::query_scalar("SELECT paykit_observation FROM orders WHERE id = $1")
        .bind(uuid(order_id))
        .fetch_one(pool)
        .await
        .expect("observation")
}

/// Short Bitcoin never takes the place of a transfer that is gone while the
/// seller decides. The transfer still becomes final once it is back, and an
/// operator gets the Bitcoin only.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn short_bitcoin_does_not_replace_a_usdt_transfer_that_disappeared(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    let transfer = usdt_leg(2, true, true, false);
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(active.invoice, active.deadline, transfer),
    );
    assert_eq!(poll_now(&f.app, at(1)).await, 1);

    let mut report = short_bitcoin_mined_late(&active);
    f.paykit
        .set_marketplace_status(active.invoice, report.clone());
    poll_now(&f.app, active.deadline + Duration::minutes(5)).await;
    let stored = facts(&pool, &order_id).await;
    assert_eq!(
        stored.paykit_request_state.as_deref(),
        Some("awaiting_seller_confirmation")
    );
    assert_eq!(stored.payment_asset.as_deref(), Some("USDT"));
    assert_eq!(stored.payment_finality.as_deref(), Some("reverted"));
    let observation = stored_observation(&pool, &order_id).await;
    assert_eq!(observation["txid"], json!(TX_HASH));
    assert_eq!(observation["disappeared"], json!(true));

    let over = active.deadline + Duration::hours(25);
    let routed = marketplace_service::bitcoin_review::route_due_seller_confirmation_windows(
        &f.app.state,
        over,
    )
    .await
    .expect("window reaper runs");
    assert_eq!(routed, 1);
    report["usdt_arbitrum"] = usdt_leg(9, true, true, true);
    f.paykit.set_marketplace_status(active.invoice, report);
    poll_now(&f.app, over + Duration::hours(1)).await;
    assert_eq!(
        facts(&pool, &order_id).await.payment_finality.as_deref(),
        Some("final")
    );
    assert_eq!(with_operator(&pool, &order_id).await, [BTC_TXID]);
}

/// The seller decides about the transfer they were shown. Another one of the
/// request doesn't take its place, and an operator gets it once.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn another_transfer_does_not_replace_the_one_the_seller_decides_about(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    let order_id = &active.order.order_id;
    let report_first = |finalized| {
        let mut leg = usdt_leg(2, true, true, finalized);
        leg["tx_hash"] = json!(transfer_for(&active));
        f.paykit.set_marketplace_status(
            active.invoice,
            usdt_status(active.invoice, active.deadline, leg),
        );
    };
    report_first(false);
    assert_eq!(poll_now(&f.app, at(1)).await, 1);

    report_second_transfer(&f, &active);
    for poll in [2, 3] {
        poll_now(&f.app, at(poll)).await;
        assert_eq!(
            stored_observation(&pool, order_id).await["txid"],
            json!(transfer_for(&active))
        );
        assert_eq!(
            facts(&pool, order_id).await.payment_finality.as_deref(),
            Some("pending"),
            "the second one's finality is not the first one's"
        );
        assert_eq!(
            with_operator(&pool, order_id).await,
            [second_transfer_for(&active)]
        );
    }

    report_first(true);
    poll_now(&f.app, at(4)).await;
    let (status, body) = confirm(&f, &f.seller.token, order_id).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["confirmation"]["confirmed_txid"],
        json!(transfer_for(&active))
    );
    let paid = facts(&pool, order_id).await;
    assert_eq!(paid.payment_finality.as_deref(), Some("final"));
}

/// Another transfer that already counts for another order is not held for this
/// one.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn another_transfer_that_counts_elsewhere_is_not_held_while_the_seller_decides(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    let other = active_order(&f).await;
    report_paid_by(&f, transfer_for(&other), &other);
    let active = active_order(&f).await;
    let order_id = &active.order.order_id;
    report_paid_by(&f, transfer_for(&active), &active);
    assert_eq!(poll_now(&f.app, at(1)).await, 2);

    report_transfer(&f, &other, &active, not_credited_leg("late", false));
    poll_now(&f.app, at(2)).await;
    assert_eq!(held_attempts(&pool, order_id).await, []);
    assert_eq!(
        stored_observation(&pool, order_id).await["txid"],
        json!(transfer_for(&active))
    );
}

/// The same for a report read before the order began to wait for its seller.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_slow_report_of_another_transfer_does_not_replace_the_first_one(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    let order_id = &active.order.order_id;
    report_second_transfer(&f, &active);
    poll_slowly(&f, active.invoice, at(1), async {
        let mut leg = usdt_leg(1, true, true, false);
        leg["tx_hash"] = json!(transfer_for(&active));
        f.paykit.set_marketplace_status(
            active.invoice,
            usdt_status(active.invoice, active.deadline, leg),
        );
        assert_eq!(poll_now(&f.app, at(2)).await, 1);
    })
    .await;
    assert_eq!(
        stored_observation(&pool, order_id).await["txid"],
        json!(transfer_for(&active))
    );
    assert_eq!(
        with_operator(&pool, order_id).await,
        [second_transfer_for(&active)]
    );
}

/// Bitcoin that Paykit saw only while the transfer was gone still reaches an
/// operator when its block comes days after the seller confirmed the USDT.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn bitcoin_seen_while_the_usdt_was_gone_reaches_an_operator(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    let report = |bitcoin, usdt| {
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: if usdt { "confirmed" } else { "detected" },
                bitcoin,
                usdt: usdt.then(|| usdt_leg(9, true, true, true)),
                paid_asset: usdt.then_some("USDT"),
            },
        )
    };
    let unfinal = usdt_leg(1, true, true, false);
    for (n, status) in [
        usdt_status(active.invoice, active.deadline, unfinal),
        report(Some(bitcoin_leg(0, true)), false),
        report(None, true),
    ]
    .into_iter()
    .enumerate()
    {
        f.paykit.set_marketplace_status(active.invoice, status);
        poll_now(&f.app, at(1 + n as i64)).await;
    }
    let (status, body) = confirm(&f, &f.seller.token, &order_id).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let paid = facts(&pool, &order_id).await;
    assert_eq!(paid.payment_asset.as_deref(), Some("USDT"));
    assert_eq!(paid.payment_finality.as_deref(), Some("final"));

    f.paykit
        .set_marketplace_status(active.invoice, report(Some(bitcoin_leg(1, true)), true));
    poll_now(&f.app, active.deadline + Duration::days(3)).await;
    assert_eq!(with_operator(&pool, &order_id).await, [BTC_TXID]);
}

/// A report of Bitcoin read before the order began to wait for its seller on
/// USDT, but applied after it, leaves the transfer in place.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_slow_bitcoin_report_does_not_replace_the_usdt_the_seller_decides_about(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    let order_id = &active.order.order_id;
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: None,
                paid_asset: Some("BTC"),
            },
        ),
    );
    poll_slowly(&f, active.invoice, at(1), async {
        let transfer = usdt_leg(1, true, true, false);
        f.paykit.set_marketplace_status(
            active.invoice,
            usdt_status(active.invoice, active.deadline, transfer),
        );
        assert_eq!(poll_now(&f.app, at(2)).await, 1);
    })
    .await;
    let stored = facts(&pool, order_id).await;
    assert_eq!(stored.payment_asset.as_deref(), Some("USDT"));
    assert_eq!(
        stored_observation(&pool, order_id).await["txid"],
        json!(TX_HASH)
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn seller_confirmed_late_or_short_usdt_keeps_its_review_route(pool: PgPool) {
    for (matched, on_time) in [(false, true), (true, false)] {
        let f = seller_fixture(pool.clone()).await;
        let active = active_order(&f).await;
        let order_id = active.order.order_id.clone();
        f.paykit.set_marketplace_status(
            active.invoice,
            status_body(
                active.invoice,
                active.deadline,
                StatusSpec {
                    payment_state: "confirmed",
                    bitcoin: None,
                    usdt: Some(usdt_leg(1, matched, on_time, false)),
                    paid_asset: None,
                },
            ),
        );
        poll_now(&f.app, at(1)).await;
        let stored = facts(&pool, &order_id).await;
        assert_ne!(
            stored.paykit_request_state.as_deref(),
            Some("awaiting_seller_confirmation"),
            "matched {matched}, on time {on_time}"
        );
        assert_ne!(stored.state, "paid");
        assert_ne!(payment_row(&pool, &order_id).await.0, "confirmed");
    }
    // A matched transfer of another amount than offered is never shown as waiting.
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    let mut leg = usdt_leg(1, true, true, false);
    leg["observed_amount"] = json!((TOTAL_USDT_UNITS + 10_000).to_string());
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(active.invoice, active.deadline, leg),
    );
    poll_now(&f.app, at(1)).await;
    let (state, _, _, _, reason) = payment_row(&pool, &order_id).await;
    assert_eq!(
        (state.as_str(), reason.as_deref()),
        ("manual_review", Some("amount_mismatch"))
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn seller_confirmed_bitcoin_through_the_paykit_method_waits_and_records_its_rail(
    pool: PgPool,
) {
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        status_body(
            active.invoice,
            active.deadline,
            StatusSpec {
                payment_state: "confirmed",
                bitcoin: Some(bitcoin_leg(3, true)),
                usdt: None,
                paid_asset: Some("BTC"),
            },
        ),
    );
    assert_eq!(poll_now(&f.app, at(1)).await, 1);
    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.state, "pending_payment");
    assert_eq!(
        stored.paykit_request_state.as_deref(),
        Some("awaiting_seller_confirmation")
    );
    assert_eq!(
        stored.payment_asset.as_deref(),
        Some("BTC"),
        "the rail is recorded at entry, so a refund can follow it"
    );
    let seen = delivered_notifications(&f.app, &f.seller.token, "bitcoin_payment_seen").await;
    assert_eq!(seen.len(), 1);
    // Later reports never confirm for the seller, and only the status is read.
    let before = f.paykit.calls().len();
    for minute in 2..5 {
        poll_now(&f.app, at(minute)).await;
        assert_eq!(facts(&pool, &order_id).await.state, "pending_payment");
    }
    let asked = || -> Vec<String> {
        let calls = f.paykit.calls().into_iter().skip(before);
        calls.map(|call| call.path).collect()
    };
    assert_eq!(asked(), ["/marketplace/payment-requests/status"; 3]);
    // The double records a path it has no route for, so the line above would
    // have shown one.
    let unknown = "/marketplace/payment-requests/receipt";
    let answer = reqwest::Client::new()
        .post(format!("{}{unknown}", f.paykit.base_url))
        .send()
        .await
        .expect("the double answers");
    assert_eq!(answer.status().as_u16(), 404);
    assert_eq!(asked().last().map(String::as_str), Some(unknown));
    let (status, body) = confirm(&f, &f.seller.token, &order_id).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["order"]["state"], json!("paid"));
    assert_eq!(
        body["confirmation"]["confirmation_basis"],
        json!("seller_attestation")
    );
    assert_eq!(payment_confirmed_events(&pool, &order_id).await, 1);
}

/// While the seller decides, the order stays with them, also when the buyer's
/// wallet replaces the payment after the deadline. They read a payment that no
/// block has as seen.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_late_replacement_leaves_the_order_with_its_seller(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    let mut replaced = bitcoin_leg(0, true);
    replaced["paid_on_time"] = json!(false);
    for (poll, payment_state, bitcoin) in [
        (1, "detected", bitcoin_leg(0, true)),
        (2, "expired", replaced),
    ] {
        f.paykit.set_marketplace_status(
            active.invoice,
            status_body(
                active.invoice,
                active.deadline,
                StatusSpec {
                    payment_state,
                    bitcoin: Some(bitcoin),
                    usdt: None,
                    paid_asset: None,
                },
            ),
        );
        poll_now(&f.app, at(poll)).await;
        let (request_state, observed): (String, String) = sqlx::query_as(
            "SELECT paykit_request_state, paykit_observation->>'state' FROM orders WHERE id = $1",
        )
        .bind(uuid(&order_id))
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            (request_state.as_str(), observed.as_str()),
            ("awaiting_seller_confirmation", "detected"),
            "poll {poll}"
        );
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_order_waiting_on_its_bitcoin_follows_the_bitcoin_leg_of_a_usdt_report(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    // Bitcoin starts the seller's window. Then USDT arrives as well, and at
    // last the Bitcoin is no longer reported.
    for (minute, bitcoin, usdt, seen) in [
        (1, Some(1), None, (1, false)),
        (2, Some(4), Some(usdt_leg(1, true, true, false)), (4, false)),
        (3, None, Some(usdt_leg(9, true, true, true)), (4, true)),
    ] {
        f.paykit.set_marketplace_status(
            active.invoice,
            status_body(
                active.invoice,
                active.deadline,
                StatusSpec {
                    payment_state: "confirmed",
                    paid_asset: bitcoin.map(|_| "BTC"),
                    bitcoin: bitcoin.map(|confirmations| bitcoin_leg(confirmations, true)),
                    usdt,
                },
            ),
        );
        poll_now(&f.app, at(minute)).await;
        let stored = facts(&pool, &order_id).await;
        assert_eq!(
            stored.paykit_request_state.as_deref(),
            Some("awaiting_seller_confirmation"),
            "minute {minute}"
        );
        assert_eq!(stored.payment_asset.as_deref(), Some("BTC"));
        assert_eq!(stored.payment_finality, None);
        let observation: Value =
            sqlx::query_scalar("SELECT paykit_observation FROM orders WHERE id = $1")
                .bind(uuid(&order_id))
                .fetch_one(&pool)
                .await
                .expect("observation");
        assert_eq!(observation["txid"], json!(BTC_TXID), "minute {minute}");
        assert_eq!(
            (&observation["confirmations"], &observation["disappeared"]),
            (&json!(seen.0), &json!(seen.1)),
            "minute {minute}"
        );
    }

    // A request Paykit reports as broken leaves the seller deciding too.
    f.paykit
        .fail_marketplace_status_with(503, "recovery_required");
    poll_now(&f.app, at(4)).await;
    assert_eq!(
        facts(&pool, &order_id)
            .await
            .paykit_request_state
            .as_deref(),
        Some("awaiting_seller_confirmation")
    );
    assert_eq!(
        payment_row(&pool, &order_id).await.0,
        "awaiting_entitlement"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_unconfirmed_usdt_payment_goes_to_review_and_the_seller_resolves_it_paid(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    let routed = marketplace_service::bitcoin_review::route_due_seller_confirmation_windows(
        &f.app.state,
        at(1)
            + Duration::seconds(
                marketplace_service::bitcoin_review::SELLER_CONFIRMATION_WINDOW_SECONDS + 1,
            ),
    )
    .await
    .expect("window reaper runs");
    assert_eq!(routed, 1);
    assert_eq!(payment_row(&pool, &order_id).await.0, "manual_review");
    let (status, body) = resolve_call(
        &f.app,
        &f.seller.token,
        &order_id,
        Some(Uuid::new_v4()),
        &json!({ "outcome": "paid" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let view = read_order(&f, &f.buyer.token, &order_id).await;
    assert_eq!(view["state"], json!("paid"));
    assert_eq!(view["payment_asset"], json!("USDT"));
}

// --- interleaving (money path) ----------------------------------------------

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn concurrent_usdt_confirmations_polls_and_the_window_reaper_pay_exactly_once(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    poll_now(&f.app, at(1)).await;
    assert_eq!(
        facts(&pool, &order_id)
            .await
            .paykit_request_state
            .as_deref(),
        Some("awaiting_seller_confirmation")
    );
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(220, true, true, true),
        ),
    );
    let reaper_at = at(2)
        + Duration::seconds(
            marketplace_service::bitcoin_review::SELLER_CONFIRMATION_WINDOW_SECONDS,
        );
    let (first, second, _polled, reaped) = tokio::join!(
        confirm(&f, &f.seller.token, &order_id),
        confirm(&f, &f.seller.token, &order_id),
        poll_now(&f.app, at(2)),
        marketplace_service::bitcoin_review::route_due_seller_confirmation_windows(
            &f.app.state,
            reaper_at,
        ),
    );
    let reaped = reaped.expect("window reaper runs");
    let answers = [first, second];
    let paid_by_seller = answers
        .iter()
        .filter(|(code, _)| *code == StatusCode::OK)
        .count();
    for (code, body) in &answers {
        if *code != StatusCode::OK {
            assert_eq!(*code, StatusCode::CONFLICT, "{body}");
        }
    }
    let payment = payment_row(&pool, &order_id).await.0;
    if reaped == 1 {
        // The reaper won: the payment waits in review, never paid twice.
        assert_eq!(paid_by_seller, 0, "{answers:?}");
        assert_eq!(payment, "manual_review");
        assert_eq!(payment_confirmed_events(&pool, &order_id).await, 0);
    } else {
        assert!(paid_by_seller >= 1, "{answers:?}");
        assert_eq!(payment, "confirmed");
        assert_eq!(facts(&pool, &order_id).await.state, "paid");
        assert_eq!(payment_confirmed_events(&pool, &order_id).await, 1);
    }
    let receipts = count(
        &pool,
        "SELECT COUNT(*) FROM receipts WHERE order_id = $1",
        &order_id,
    )
    .await;
    assert!(receipts <= 1, "at most one receipt: {receipts}");
}

// ---------------------------------------------------------------------------
// Requests paykit-server no longer knows
// ---------------------------------------------------------------------------

async fn payment_and_reason(pool: &PgPool, order_id: &str) -> (String, Option<String>) {
    let (state, _, _, _, reason) = payment_row(pool, order_id).await;
    (state, reason)
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_request_paykit_no_longer_knows_goes_to_review_after_the_deadline(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();

    // The double has no status for the invoice: paykit-server's own 404.
    assert_eq!(
        poll_now(&f.app, active.deadline - Duration::minutes(1)).await,
        0
    );
    assert_eq!(
        payment_and_reason(&pool, &order_id).await,
        ("awaiting_entitlement".to_string(), None),
        "until the deadline the service keeps asking"
    );

    assert_eq!(
        poll_now(&f.app, active.deadline + Duration::minutes(5)).await,
        1
    );
    assert_eq!(
        payment_and_reason(&pool, &order_id).await,
        (
            "manual_review".to_string(),
            Some("upstream_inconsistent".to_string())
        )
    );
    let notices = delivered_notifications(&f.app, &f.seller.token, "bitcoin_manual_review").await;
    assert_eq!(notices.len(), 1);

    // In review neither a later poll nor the end of the hold moves the order.
    let later = active.deadline + Duration::minutes(10);
    assert_eq!(poll_now(&f.app, later).await, 0);
    expire_due_payment_windows(&f.app.state, later)
        .await
        .expect("expiry runs");
    assert_eq!(facts(&pool, &order_id).await.state, "pending_payment");
    assert_eq!(payment_row(&pool, &order_id).await.0, "manual_review");
}

/// Nothing says what the buyer paid, if anything: no refund can be recorded,
/// and the seller still has a way out, also when the unit is gone.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn the_seller_ends_the_review_of_a_request_paykit_lost(pool: PgPool) {
    for (outcome, unit_gone) in [("paid", false), ("abandoned", false), ("abandoned", true)] {
        let case = format!("{outcome}, unit gone: {unit_gone}");
        let f = fixture(pool.clone(), Setup::both()).await;
        let active = active_order(&f).await;
        let order_id = &active.order.order_id;
        if unit_gone {
            expire_due_payment_windows(&f.app.state, active.deadline + Duration::minutes(2))
                .await
                .expect("expiry runs");
            assert_eq!(facts(&pool, order_id).await.state, "cancelled");
            sqlx::query(
                "UPDATE listings SET available_quantity = 0, reserved_quantity = 0, \
                 sold_quantity = total_quantity, state = 'sold' WHERE aggregate_id = $1",
            )
            .bind(listing_aggregate(&f.seller.pubky))
            .execute(&pool)
            .await
            .expect("the unit is sold");
        }
        assert_eq!(
            poll_now(&f.app, active.deadline + Duration::minutes(5)).await,
            1,
            "{case}"
        );

        let resolve = async |body: Value| {
            let key = Some(Uuid::new_v4());
            resolve_call(&f.app, &f.seller.token, order_id, key, &body).await
        };
        for reference in [BTC_TXID, TX_HASH] {
            let (status, body) = resolve(json!({
                "outcome": "refunded", "external_refund_reference": reference
            }))
            .await;
            assert_eq!(status, StatusCode::CONFLICT, "{case}: {body}");
            assert_eq!(body["error"]["code"], json!("INVALID_STATE"), "{case}");
            assert_eq!(
                body["error"]["reason"],
                json!("refund_payment_unknown"),
                "{case}"
            );
        }
        if unit_gone {
            let (status, body) = resolve(json!({ "outcome": "paid" })).await;
            assert_eq!(status, StatusCode::CONFLICT, "{case}: {body}");
            assert_eq!(body["error"]["reason"], json!("stock_unavailable"));
        }
        assert_eq!(payment_row(&pool, order_id).await.0, "manual_review");

        let (status, body) = resolve(json!({ "outcome": outcome })).await;
        assert_eq!(status, StatusCode::OK, "{case}: {body}");
        let ended = match outcome {
            "paid" => ("paid", "confirmed"),
            _ => ("cancelled", "expired"),
        };
        assert_eq!(facts(&pool, order_id).await.state, ended.0, "{case}");
        assert_eq!(payment_row(&pool, order_id).await.0, ended.1, "{case}");
    }
}

/// Money can be seen while an older poll is still waiting for its answer.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_old_answer_never_takes_an_order_from_its_seller(pool: PgPool) {
    let broken = PaykitStatusOutcome::ManualReview {
        reason: "recovery_required".to_string(),
        observation: None,
    };
    for old in [PaykitStatusOutcome::NotFound, broken] {
        let f = seller_fixture(pool.clone()).await;
        let active = active_order(&f).await;
        let order_id = &active.order.order_id;
        f.paykit.set_marketplace_status(
            active.invoice,
            usdt_status(
                active.invoice,
                active.deadline,
                usdt_leg(1, true, true, false),
            ),
        );
        let source = SlowStatus {
            payments: f.app.state.payments.clone().expect("payments runtime"),
            slow: active.invoice,
            report: Mutex::new(Some((old.clone(), None))),
            asked: Arc::new(Notify::new()),
            answer: Arc::new(Notify::new()),
        };
        let after = active.deadline + Duration::minutes(5);
        let old_poll = verify_due_paykit_payments(&f.app.state, &source, after);
        let meanwhile = async {
            source.asked.notified().await;
            let applied = poll_now(&f.app, after + Duration::minutes(5)).await;
            source.answer.notify_one();
            applied
        };
        let (old_applied, applied) =
            in_time(Box::pin(async { tokio::join!(old_poll, meanwhile) })).await;
        assert_eq!(applied, 1, "{old:?}");
        assert_eq!(old_applied.expect("the old poll runs"), 0, "{old:?}");
        assert_eq!(
            facts(&pool, order_id).await.paykit_request_state.as_deref(),
            Some("awaiting_seller_confirmation"),
            "{old:?}"
        );
        let (status, body) = confirm(&f, &f.seller.token, order_id).await;
        assert_eq!(status, StatusCode::OK, "{old:?}: {body}");
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_404_that_is_not_paykits_own_moves_nothing(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let foreign = json!({ "error": { "code": "not_found", "message": "no route", "path": "/" } });
    for (minutes, body) in [
        (5, String::new()),
        (10, "<h1>404 Not Found</h1>".to_string()),
        (15, json!({ "error": { "code": "not_found" } }).to_string()),
        (20, foreign.to_string()),
    ] {
        f.paykit.fail_marketplace_status_with_body(404, &body);
        let after = active.deadline + Duration::minutes(minutes);
        assert_eq!(poll_now(&f.app, after).await, 0, "{body}");
        assert_eq!(
            payment_and_reason(&pool, &active.order.order_id).await,
            ("awaiting_entitlement".to_string(), None),
            "{body}"
        );
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn many_unknown_requests_in_one_pass_move_nothing(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let mut orders = Vec::new();
    for _ in 0..11 {
        orders.push(active_order(&f).await);
    }
    let after = orders.last().expect("orders").deadline + Duration::minutes(5);
    assert_eq!(poll_now(&f.app, after).await, 0);
    for active in &orders {
        assert_eq!(
            payment_and_reason(&pool, &active.order.order_id).await.0,
            "awaiting_entitlement"
        );
    }

    // One of them is known again: ten unknown ones go to review.
    let known = &orders[0];
    f.paykit.set_marketplace_status(
        known.invoice,
        nothing_observed(known.invoice, known.deadline),
    );
    assert_eq!(poll_now(&f.app, after + Duration::minutes(5)).await, 10);
    assert_eq!(
        payment_and_reason(&pool, &known.order.order_id).await.0,
        "awaiting_entitlement"
    );
}

/// Paid orders are polled for another day and never leave that way, so they
/// say nothing about the unpaid one beside them.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn many_paid_unknown_requests_do_not_hold_up_an_unpaid_one(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    for _ in 0..11 {
        let paid = active_order(&f).await;
        f.paykit.set_marketplace_status(
            paid.invoice,
            usdt_status(paid.invoice, paid.deadline, usdt_leg(220, true, true, true)),
        );
    }
    assert_eq!(poll_now(&f.app, at(1)).await, 11);
    let lost = active_order(&f).await;
    let order_id = &lost.order.order_id;
    // Seen, but in no block yet, when the request is lost.
    f.paykit.set_marketplace_status(
        lost.invoice,
        status_body(
            lost.invoice,
            lost.deadline,
            StatusSpec {
                payment_state: "detected",
                bitcoin: Some(bitcoin_leg(0, true)),
                usdt: None,
                paid_asset: None,
            },
        ),
    );
    poll_now(&f.app, at(2)).await;
    assert_eq!(
        facts(&pool, order_id).await.paykit_request_state.as_deref(),
        Some("detected")
    );

    f.paykit.fail_marketplace_status_with(404, "not_found");
    let after = lost.deadline + Duration::minutes(5);
    assert_eq!(poll_now(&f.app, after).await, 1);
    assert_eq!(payment_row(&pool, order_id).await.0, "manual_review");
    let paid: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM orders WHERE state = 'paid'")
        .fetch_one(&pool)
        .await
        .expect("count");
    assert_eq!(paid, 11);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn seen_money_keeps_waiting_for_the_seller_when_its_request_is_unknown(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(1, true, true, false),
        ),
    );
    assert_eq!(poll_now(&f.app, at(1)).await, 1);
    f.paykit.fail_marketplace_status_with(404, "not_found");
    assert_eq!(
        poll_now(&f.app, active.deadline + Duration::minutes(5)).await,
        0
    );
    assert_eq!(
        facts(&pool, &order_id)
            .await
            .paykit_request_state
            .as_deref(),
        Some("awaiting_seller_confirmation")
    );
    let (status, body) = confirm(&f, &f.seller.token, &order_id).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

/// Short Bitcoin mined late leaves a USDT transfer that isn't final in charge
/// of the order: nothing ships until it is, and the Bitcoin reaches an operator.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn short_bitcoin_beside_unfinal_usdt_does_not_let_the_order_ship(pool: PgPool) {
    for (case, case_number, leg) in [
        ("late USDT", "1", usdt_leg(1, true, false, false)),
        ("short USDT", "2", usdt_leg(1, false, false, false)),
        (
            "USDT not credited",
            "3",
            not_credited_leg("request_ended", false),
        ),
    ] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let active = active_order(&f).await;
        let order_id = active.order.order_id.clone();
        let mut report = short_bitcoin_mined_late(&active);
        report["usdt_arbitrum"] = leg;
        // A transfer of its own: one counts for one order only.
        report["usdt_arbitrum"]["tx_hash"] = json!(format!("0x{}", case_number.repeat(64)));
        f.paykit.set_marketplace_status(active.invoice, report);
        poll_now(&f.app, at(1)).await;
        let (payment, _) = payment_and_reason(&pool, &order_id).await;
        assert_eq!(payment, "manual_review", "{case}");
        let stored = facts(&pool, &order_id).await;
        assert_eq!(stored.payment_asset.as_deref(), Some("USDT"), "{case}");
        assert_eq!(
            stored.payment_finality.as_deref(),
            Some("pending"),
            "{case}"
        );

        assert_eq!(with_operator(&pool, &order_id).await, [BTC_TXID], "{case}");

        let paid = json!({ "outcome": "paid" });
        let key = Some(Uuid::new_v4());
        let (status, body) = resolve_call(&f.app, &f.seller.token, &order_id, key, &paid).await;
        assert_eq!(status, StatusCode::OK, "{case}: {body}");
        let revision = facts(&pool, &order_id).await.revision;
        let (status, body) = execute(&f.app, &f.seller.token, &ship(&order_id, revision, 1)).await;
        assert_eq!(status, StatusCode::CONFLICT, "{case}: {body}");
        assert_eq!(
            body["error"]["reason"],
            json!("payment_not_final"),
            "{case}"
        );

        poll_now(&f.app, at(2)).await;
        assert_eq!(with_operator(&pool, &order_id).await, [BTC_TXID], "{case}");
    }
}

/// A closed review isn't opened again: short Bitcoin on an earlier released
/// request then goes to an operator.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn short_bitcoin_on_a_released_request_after_an_abandoned_review_goes_to_an_operator(
    pool: PgPool,
) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let first = active_order(&f).await;
    let order_id = first.order.order_id.clone();
    let released = first.invoice;
    let mut report = short_bitcoin_mined_late(&first);
    assert_eq!(refuse(&f, &first, at(1)).await, 1);
    let second = bind_again(&f, first.order).await;
    f.paykit
        .set_marketplace_status(second.invoice, short_bitcoin_mined_late(&second));
    poll_now(&f.app, at(20)).await;
    let abandoned = json!({ "outcome": "abandoned", "reason": "returned it" });
    let key = Some(Uuid::new_v4());
    let (status, body) = resolve_call(&f.app, &f.seller.token, &order_id, key, &abandoned).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let closed = payment_and_reason(&pool, &order_id).await;
    let notices = review_notices(&f).await;

    report["request_state"] = json!("rejected");
    report["bitcoin"]["txid"] = json!("9".repeat(64));
    f.paykit.set_marketplace_status(released, report);
    // Due again: a released request is looked at less and less often.
    sqlx::query("UPDATE paykit_superseded_attempts SET next_check_at = NULL")
        .execute(&pool)
        .await
        .expect("due again");
    poll_now(&f.app, at(40)).await;
    poll_now(&f.app, at(60)).await;

    assert_eq!(with_operator(&pool, &order_id).await, ["9".repeat(64)]);
    assert_eq!(payment_and_reason(&pool, &order_id).await, closed);
    assert_eq!(review_notices(&f).await, notices);
}

/// The seller's decision also holds once the transfer it was about has paid
/// another order and the review has ended: Bitcoin seen on the earlier request
/// before that, and mined after it, goes to an operator.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn short_bitcoin_on_a_released_request_after_a_closed_review_ended_goes_to_an_operator(
    pool: PgPool,
) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let first = active_order(&f).await;
    let order_id = first.order.order_id.clone();
    let released = first.invoice;
    let mut mined = short_bitcoin_mined_late(&first);
    mined["request_state"] = json!("rejected");
    mined["bitcoin"]["txid"] = json!("9".repeat(64));
    let mut seen = mined.clone();
    seen["payment_state"] = json!("detected");
    seen["bitcoin"]["confirmations"] = json!(0);
    assert_eq!(refuse(&f, &first, at(1)).await, 1);
    let second = bind_again(&f, first.order).await;

    f.paykit.set_marketplace_status(released, seen);
    report_late_transfer(&f, &second, Some(PAYMENT_ADDRESS));
    poll_now(&f.app, at(20)).await;
    resolve_review(&f, &order_id, "abandoned").await;
    let other = active_order(&f).await;
    report_paid_by_the_transfer_for(&f, &second, &other);
    f.paykit.set_marketplace_status(
        second.invoice,
        nothing_observed(second.invoice, second.deadline),
    );
    poll_now(&f.app, at(21)).await;
    assert_eq!(facts(&pool, &other.order.order_id).await.state, "paid");
    poll_now(&f.app, second.deadline + Duration::hours(24)).await;
    assert_unpaid(&f, &second, "expired", "the review has ended").await;
    let notices = review_notices(&f).await;

    f.paykit.set_marketplace_status(released, mined);
    poll_now(&f.app, second.deadline + Duration::days(2)).await;

    assert_eq!(with_operator(&pool, &order_id).await, ["9".repeat(64)]);
    assert_unpaid(&f, &second, "expired", "the Bitcoin was mined").await;
    assert_eq!(review_notices(&f).await, notices);
}

/// A report read before a review opened, but applied after the seller closed
/// it, doesn't open it again. Money that the review wasn't about goes to an
/// operator. The order was cancelled before: closing the review of an open one
/// cancels it, and then a report read before is dropped.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_slow_report_does_not_reopen_a_review_the_seller_closed(pool: PgPool) {
    for (case, bitcoin, transfer) in [
        ("the same transfer", false, true),
        ("Bitcoin", true, false),
        ("both", true, true),
        ("short Bitcoin and the transfer", true, true),
    ] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let active = active_order(&f).await;
        let order_id = &active.order.order_id;
        cancel_order(&f, &active).await;
        let usdt = transfer.then(|| {
            let mut leg = not_credited_leg("late", false);
            leg["tx_hash"] = json!(transfer_for(&active));
            leg
        });
        let report = if case.starts_with("short") {
            let mut report = short_bitcoin_mined_late(&active);
            report["usdt_arbitrum"] = json!(usdt);
            report
        } else {
            status_body(
                active.invoice,
                active.deadline,
                StatusSpec {
                    payment_state: "confirmed",
                    bitcoin: bitcoin.then(|| bitcoin_leg(3, true)),
                    usdt,
                    paid_asset: bitcoin.then_some("BTC"),
                },
            )
        };
        f.paykit.set_marketplace_status(active.invoice, report);
        let mut closed = None;
        poll_slowly(&f, active.invoice, at(1), async {
            report_late_transfer(&f, &active, None);
            assert_eq!(poll_now(&f.app, at(2)).await, 1, "{case}");
            resolve_review(&f, order_id, "abandoned").await;
            let payment = payment_and_reason(&pool, order_id).await;
            closed = Some((payment, review_notices(&f).await));
        })
        .await;

        let now = (
            payment_and_reason(&pool, order_id).await,
            review_notices(&f).await,
        );
        assert_eq!(Some(now), closed, "{case}");
        let held = if bitcoin { vec![BTC_TXID] } else { vec![] };
        assert_eq!(with_operator(&pool, order_id).await, held, "{case}");
    }
}

/// The same when the seller has decided about both payments: neither is an
/// operator's.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_slow_report_of_both_payments_the_seller_decided_about_holds_neither(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    for paid_first in ["BTC", "USDT"] {
        let active = active_order(&f).await;
        let order_id = &active.order.order_id;
        cancel_order(&f, &active).await;
        let mut leg = usdt_leg(1, true, true, false);
        leg["tx_hash"] = json!(transfer_for(&active));
        f.paykit.set_marketplace_status(
            active.invoice,
            bitcoin_beside(&active, Some(leg), paid_first),
        );
        let mut closed = None;
        poll_slowly(&f, active.invoice, at(1), async {
            assert_eq!(poll_now(&f.app, at(2)).await, 1, "{paid_first}");
            resolve_review(&f, order_id, "abandoned").await;
            closed = Some(payment_and_reason(&pool, order_id).await);
        })
        .await;
        poll_now(&f.app, at(3)).await;

        assert_eq!(
            Some(payment_and_reason(&pool, order_id).await),
            closed,
            "{paid_first}"
        );
        assert_eq!(
            with_operator(&pool, order_id).await,
            [""; 0],
            "{paid_first}"
        );
    }
}

/// A payment that can't complete its order is looked at again before it opens a
/// review. If a decision was recorded by then, it goes to an operator.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_decision_made_while_a_payment_fails_to_complete_the_order_stands(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = &active.order.order_id;
    // The item is gone, so the payment can't complete the order. The decision
    // shows from the second look at it on.
    for change in [
        "UPDATE orders SET stock_held = FALSE",
        "INSERT INTO paykit_manual_resolutions \
         (order_id, payment_id, resolution_id, outcome, basis, resolved_at, request_hash, \
          response, event_id, created_at) \
         SELECT order_id, id, gen_random_uuid(), 'abandoned', 'seller_unresponsive', now(), \
          'hash', '{}', (SELECT id FROM events LIMIT 1), now() FROM payments",
        "ALTER TABLE paykit_manual_resolutions RENAME TO decisions",
        "CREATE SEQUENCE looks",
        "CREATE VIEW paykit_manual_resolutions AS \
         SELECT * FROM decisions WHERE nextval('looks') > 1",
    ] {
        sqlx::query(change).execute(&pool).await.expect(change);
    }
    let before = payment_and_reason(&pool, order_id).await;

    f.paykit
        .set_marketplace_status(active.invoice, bitcoin_beside(&active, None, "BTC"));
    poll_now(&f.app, at(1)).await;

    let looks: i64 = sqlx::query_scalar("SELECT last_value FROM looks")
        .fetch_one(&pool)
        .await
        .expect("looks");
    assert_eq!(looks, 2, "looked before and after the order refused it");
    assert_eq!(payment_and_reason(&pool, order_id).await, before);
    assert_eq!(with_operator(&pool, order_id).await, [BTC_TXID]);
}

/// The transaction of the buyer's n-th Bitcoin payment.
fn bitcoin_txid(n: u8) -> String {
    format!("{n:064}")
}

/// Reports the buyer's n-th Bitcoin payment alone, on time.
fn report_nth_bitcoin(f: &Fixture, active: &Active, n: u8, confirmations: u32, matched: bool) {
    let mut bitcoin = bitcoin_leg(confirmations, matched);
    bitcoin["txid"] = json!(bitcoin_txid(n));
    if !matched {
        bitcoin["observed_sats"] = json!(quoted_sats() - 1_000);
    }
    let report = status_body(
        active.invoice,
        active.deadline,
        StatusSpec {
            payment_state: if confirmations > 0 {
                "confirmed"
            } else {
                "detected"
            },
            bitcoin: Some(bitcoin),
            usdt: None,
            paid_asset: matched.then_some("BTC"),
        },
    );
    f.paykit.set_marketplace_status(active.invoice, report);
}

/// An order in review because its first Bitcoin payment is short.
async fn short_bitcoin_in_review(f: &Fixture) -> Active {
    let active = active_order(f).await;
    report_nth_bitcoin(f, &active, 1, 1, false);
    assert_eq!(poll_now(&f.app, at(1)).await, 1);
    assert_eq!(
        payment_and_reason(&f.app.pool, &active.order.order_id).await,
        ("manual_review".into(), Some("amount_mismatch".into()))
    );
    active
}

/// A buyer whose first Bitcoin payment was short pays again. Each further
/// payment in a block reaches an operator once, whether the seller has closed
/// the review or not and however they did. The order keeps the first payment
/// and the decision. Polls end two weeks after the review, as for USDT.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_second_bitcoin_payment_after_a_short_one_reaches_an_operator(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    for outcome in [None, Some("paid"), Some("refunded"), Some("abandoned")] {
        let active = short_bitcoin_in_review(&f).await;
        let order_id = &active.order.order_id;
        if let Some(outcome) = outcome {
            let mut resolution = json!({ "outcome": outcome, "reason": "checked my wallet" });
            if outcome == "refunded" {
                resolution["external_refund_reference"] =
                    json!(format!("{0}{0}", active.invoice.simple()));
            }
            let key = Some(Uuid::new_v4());
            let (status, body) =
                resolve_call(&f.app, &f.seller.token, order_id, key, &resolution).await;
            assert_eq!(status, StatusCode::OK, "{outcome:?}: {body}");
        }
        let decided = (
            facts(&pool, order_id).await.state,
            payment_and_reason(&pool, order_id).await,
            stored_observation(&pool, order_id).await,
            receipts(&pool, order_id).await,
        );

        let later = active.deadline + Duration::days(3);
        let (second, third) = (bitcoin_txid(2), bitcoin_txid(3));
        for (hour, n, confirmations, held) in [
            (0, 2, 0, vec![]),
            (1, 2, 1, vec![&second]),
            (2, 2, 2, vec![&second]),
            (3, 1, 9, vec![&second]),
            (4, 3, 1, vec![&third, &second]),
            (5, 2, 5, vec![&third, &second]),
        ] {
            report_nth_bitcoin(&f, &active, n, confirmations, n != 1);
            poll_now(&f.app, later + Duration::hours(hour)).await;
            assert_eq!(
                with_operator(&pool, order_id)
                    .await
                    .iter()
                    .collect::<Vec<_>>(),
                held,
                "{outcome:?}, hour {hour}"
            );
        }

        report_nth_bitcoin(&f, &active, 4, 1, true);
        poll_now(&f.app, at(2) + Duration::days(14)).await;
        assert_eq!(
            with_operator(&pool, order_id).await,
            [third, second],
            "{outcome:?}: not polled any more"
        );
        let now = (
            facts(&pool, order_id).await.state,
            payment_and_reason(&pool, order_id).await,
            stored_observation(&pool, order_id).await,
            receipts(&pool, order_id).await,
        );
        assert_eq!(now, decided, "{outcome:?}");
    }
}

/// The payment that the one the operator got last may replace.
async fn may_replace(pool: &PgPool, order_id: &str) -> Option<String> {
    sqlx::query_scalar(
        "SELECT observation->>'may_replace' FROM paykit_superseded_attempts WHERE order_id = $1",
    )
    .bind(uuid(order_id))
    .fetch_one(pool)
    .await
    .expect("operator's entry")
}

/// A buyer whose payment is stuck pays again, or replaces it with a higher fee.
/// Paykit doesn't say which, so an operator gets the one in a block with the
/// payment it may replace. They have it once, also if the first one gets into a
/// block as well.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn bitcoin_after_an_unconfirmed_payment_in_review_reaches_an_operator(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    for closed in [false, true] {
        let active = active_order(&f).await;
        let order_id = &active.order.order_id;
        report_nth_bitcoin(&f, &active, 1, 0, true);
        poll_now(&f.app, at(1)).await;
        let over = at(1) + Duration::hours(25);
        if closed {
            give_bitcoin_up(&f, order_id, over).await;
        } else {
            let routed =
                marketplace_service::bitcoin_review::route_due_seller_confirmation_windows(
                    &f.app.state,
                    over,
                )
                .await
                .expect("window reaper runs");
            assert_eq!(routed, 1);
        }

        let (first, second, third) = (bitcoin_txid(1), bitcoin_txid(2), bitcoin_txid(3));
        for (hours, n, held, replaces) in [
            (1, 2, vec![&second], Some(&first)),
            (2, 2, vec![&second], Some(&first)),
            (3, 1, vec![&second], Some(&first)),
            (4, 2, vec![&second], Some(&first)),
            (5, 3, vec![&third, &second], None),
        ] {
            report_nth_bitcoin(&f, &active, n, 1, true);
            poll_now(&f.app, over + Duration::hours(hours)).await;
            let case = format!("closed {closed}, hour {hours}");
            assert_eq!(
                with_operator(&pool, order_id)
                    .await
                    .iter()
                    .collect::<Vec<_>>(),
                held,
                "{case}"
            );
            assert_eq!(
                may_replace(&pool, order_id).await.as_ref(),
                replaces,
                "{case}"
            );
        }
        let shown = stored_observation(&pool, order_id).await;
        assert_eq!(shown["txid"], json!(first), "closed {closed}");
    }
}

/// A block can be undone, and the payment in it replaced. An operator gets the
/// payment that a block has instead, once, with the one it may replace. The
/// order still shows the first one.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn bitcoin_after_a_payment_lost_its_block_reaches_an_operator(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    for without_block in ["detected", "undetected", "expired"] {
        let active = short_bitcoin_in_review(&f).await;
        let order_id = &active.order.order_id;
        let mut lost = short_bitcoin_mined_late(&active);
        lost["payment_state"] = json!(without_block);
        lost["bitcoin"]["txid"] = json!(bitcoin_txid(1));
        lost["bitcoin"]["confirmations"] = json!(0);
        f.paykit.set_marketplace_status(active.invoice, lost);
        poll_now(&f.app, at(2)).await;
        assert_eq!(held_attempts(&pool, order_id).await, [], "{without_block}");

        for (poll, n) in [(3, 2), (4, 1), (5, 2)] {
            report_nth_bitcoin(&f, &active, n, 1, n != 1);
            poll_now(&f.app, at(poll)).await;
            assert_eq!(
                (
                    with_operator(&pool, order_id).await,
                    may_replace(&pool, order_id).await
                ),
                (vec![bitcoin_txid(2)], Some(bitcoin_txid(1))),
                "{without_block}, poll {poll}"
            );
        }
        let shown = stored_observation(&pool, order_id).await;
        assert_eq!(shown["txid"], json!(bitcoin_txid(1)), "{without_block}");
        assert_eq!(shown["confirmations"], json!(1), "{without_block}");
    }
}

/// The payment of an order that was paid without a review can still be replaced
/// with a higher fee. Nobody has to look at that, unless the first payment gets
/// into a block too or the amount is another one.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_fee_bump_after_an_order_is_paid_reaches_an_operator_only_if_both_confirm(pool: PgPool) {
    for by_seller in [false, true] {
        let f = if by_seller {
            seller_fixture(pool.clone()).await
        } else {
            fixture(pool.clone(), Setup::both()).await
        };
        for same_amount in [true, false] {
            let case = format!("by seller {by_seller}, same amount {same_amount}");
            let active = active_order(&f).await;
            let order_id = &active.order.order_id;
            report_nth_bitcoin(&f, &active, 1, u32::from(!by_seller), true);
            poll_now(&f.app, at(1)).await;
            if by_seller {
                let (status, body) = confirm(&f, &f.seller.token, order_id).await;
                assert_eq!(status, StatusCode::OK, "{case}: {body}");
            }
            assert_eq!(facts(&pool, order_id).await.state, "paid", "{case}");
            report_nth_bitcoin(&f, &active, 1, 0, true);
            poll_now(&f.app, at(2)).await;

            report_nth_bitcoin(&f, &active, 2, 1, same_amount);
            poll_now(&f.app, at(3)).await;
            if same_amount {
                assert_eq!(held_attempts(&pool, order_id).await, [], "{case}");
            } else {
                assert_eq!(
                    may_replace(&pool, order_id).await,
                    Some(bitcoin_txid(1)),
                    "{case}"
                );
            }

            report_nth_bitcoin(&f, &active, 1, 1, true);
            poll_now(&f.app, at(4)).await;
            assert_eq!(
                with_operator(&pool, order_id).await,
                [bitcoin_txid(2)],
                "{case}"
            );
            assert_eq!(facts(&pool, order_id).await.state, "paid", "{case}");
        }
    }
}

/// While the seller decides, a short payment in a block can take the place of
/// the first one, until Paykit names the first one again. An operator gets the
/// short one, and the seller confirms the other.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn short_bitcoin_seen_while_the_seller_decides_reaches_an_operator(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    let order_id = &active.order.order_id;
    let (first, short) = (bitcoin_txid(1), bitcoin_txid(2));
    for (poll, n, confirmations, shown, held) in [
        (1, 1, 0, (&first, 0), vec![]),
        (2, 2, 1, (&short, 1), vec![]),
        (3, 1, 0, (&first, 0), vec![&short]),
        (4, 2, 2, (&first, 0), vec![&short]),
        (5, 1, 1, (&first, 1), vec![&short]),
    ] {
        report_nth_bitcoin(&f, &active, n, confirmations, n == 1);
        poll_now(&f.app, at(poll)).await;
        let stored = stored_observation(&pool, order_id).await;
        assert_eq!(
            (&stored["txid"], &stored["confirmations"]),
            (&json!(shown.0), &json!(shown.1)),
            "poll {poll}"
        );
        assert_eq!(
            with_operator(&pool, order_id)
                .await
                .iter()
                .collect::<Vec<_>>(),
            held,
            "poll {poll}"
        );
    }
    assert_eq!(may_replace(&pool, order_id).await, Some(first));

    let (status, body) = confirm(&f, &f.seller.token, order_id).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(facts(&pool, order_id).await.state, "paid");
    poll_now(&f.app, at(6)).await;
    assert_eq!(with_operator(&pool, order_id).await, [short]);
}

/// A payment of the right amount that lost its block stays with the seller,
/// marked as gone, when Paykit names a short one instead. An operator gets the
/// short one.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn short_bitcoin_does_not_replace_a_payment_the_seller_decides_about(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    let order_id = &active.order.order_id;
    for (poll, n, gone) in [(1, 1, false), (2, 2, true), (3, 2, true), (4, 1, false)] {
        report_nth_bitcoin(&f, &active, n, 1, n == 1);
        poll_now(&f.app, at(poll)).await;
        let stored = stored_observation(&pool, order_id).await;
        assert_eq!(
            (&stored["txid"], &stored["disappeared"]),
            (&json!(bitcoin_txid(1)), &json!(gone)),
            "poll {poll}"
        );
        if gone {
            assert_gone_cannot_be_confirmed(&f, order_id).await;
        }
    }
    assert_eq!(
        (
            with_operator(&pool, order_id).await,
            may_replace(&pool, order_id).await
        ),
        (vec![bitcoin_txid(2)], Some(bitcoin_txid(1)))
    );
    let (status, body) = confirm(&f, &f.seller.token, order_id).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

/// The seller can't confirm a payment that is gone while Paykit reported another
/// in its place, or one that has paid for something else. Trying changes nothing.
async fn assert_gone_cannot_be_confirmed(f: &Fixture, order_id: &str) {
    let (status, body) = confirm(f, &f.seller.token, order_id).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(
        body["error"]["reason"],
        json!("confirmation_observation_mismatch")
    );
    let stored = facts(&f.app.pool, order_id).await;
    assert_eq!(stored.state, "pending_payment");
    assert_eq!(
        stored.paykit_request_state.as_deref(),
        Some("awaiting_seller_confirmation")
    );
}

/// A payment that no block has doesn't take the place of one of the right amount
/// that a block had. It does once a block has it, and an operator gets the first.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn unconfirmed_bitcoin_does_not_replace_a_payment_the_seller_decides_about(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    for comes_back in [true, false] {
        let active = active_order(&f).await;
        let order_id = &active.order.order_id;
        report_nth_bitcoin(&f, &active, 1, 1, true);
        poll_now(&f.app, at(1)).await;
        report_nth_bitcoin(&f, &active, 2, 0, true);
        poll_now(&f.app, at(2)).await;
        let stored = stored_observation(&pool, order_id).await;
        assert_eq!(
            (&stored["txid"], &stored["disappeared"]),
            (&json!(bitcoin_txid(1)), &json!(true))
        );
        assert_eq!(held_attempts(&pool, order_id).await, []);
        assert_gone_cannot_be_confirmed(&f, order_id).await;
        let nothing = nothing_observed(active.invoice, active.deadline);
        f.paykit.set_marketplace_status(active.invoice, nothing);
        poll_now(&f.app, at(3)).await;
        assert_gone_cannot_be_confirmed(&f, order_id).await;

        // Seen again, but in no block yet.
        report_nth_bitcoin(&f, &active, 1, 0, true);
        poll_now(&f.app, at(4)).await;
        let stored = stored_observation(&pool, order_id).await;
        assert_eq!(stored["confirmations"], json!(0));
        assert_gone_cannot_be_confirmed(&f, order_id).await;

        let (kept, held) = if comes_back {
            (1, vec![])
        } else {
            (2, vec![bitcoin_txid(1)])
        };
        report_nth_bitcoin(&f, &active, kept, 1, true);
        poll_now(&f.app, at(5)).await;
        assert_eq!(with_operator(&pool, order_id).await, held, "{comes_back}");
        let (status, body) = confirm(&f, &f.seller.token, order_id).await;
        assert_eq!(status, StatusCode::OK, "{comes_back}: {body}");
        assert_eq!(
            body["confirmation"]["confirmed_txid"],
            json!(bitcoin_txid(kept))
        );
    }
}

/// Payments on the other rail that Paykit names one after the other while the
/// seller decides: an operator gets each of them once, also those that it no
/// longer names.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn every_payment_beside_the_one_the_seller_decides_about_reaches_an_operator(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    for (paid_on, in_review) in [("USDT", false), ("USDT", true), ("BTC", false)] {
        let case = format!("{paid_on}, in review {in_review}");
        let active = active_order(&f).await;
        let order_id = &active.order.order_id;
        let mut leg = usdt_leg(1, true, true, true);
        leg["tx_hash"] = json!(transfer_for(&active));
        let (own, others) = if paid_on == "USDT" {
            let others = [bitcoin_txid(1), bitcoin_txid(2)];
            (
                usdt_status(active.invoice, active.deadline, leg.clone()),
                others,
            )
        } else {
            let others = [transfer_for(&active), second_transfer_for(&active)];
            (bitcoin_beside(&active, None, "BTC"), others)
        };
        f.paykit.set_marketplace_status(active.invoice, own.clone());
        assert_eq!(poll_now(&f.app, at(1)).await, 1, "{case}");

        // Short Bitcoin alone, as while the transfer is gone, or another transfer.
        for (n, txid) in (1u8..).zip(&others) {
            if paid_on == "USDT" {
                report_nth_bitcoin(&f, &active, n, 1, false);
            } else {
                leg["tx_hash"] = json!(txid);
                let both = bitcoin_beside(&active, Some(leg.clone()), "BTC");
                f.paykit.set_marketplace_status(active.invoice, both);
            }
            for again in [0, 1] {
                poll_now(&f.app, at(2 * i64::from(n) + again)).await;
            }
            if paid_on == "USDT" {
                assert_gone_cannot_be_confirmed(&f, order_id).await;
            }
        }
        if paid_on == "USDT" {
            leg["confirmations"] = json!(0);
            leg["finalized"] = json!(false);
            let mut no_block = mismatched_usdt_status(&active, leg.clone());
            no_block["payment_state"] = json!("detected");
            f.paykit.set_marketplace_status(active.invoice, no_block);
            poll_now(&f.app, at(6)).await;
            let stored = stored_observation(&pool, order_id).await;
            assert_eq!(stored["confirmations"], json!(0), "{case}");
            assert_gone_cannot_be_confirmed(&f, order_id).await;
        }
        f.paykit.set_marketplace_status(active.invoice, own);
        poll_now(&f.app, at(7)).await;
        assert_eq!(held_attempts(&pool, order_id).await, [], "{case}");
        let mut after = at(8);
        if in_review {
            after = at(1) + Duration::hours(25);
            let routed =
                marketplace_service::bitcoin_review::route_due_seller_confirmation_windows(
                    &f.app.state,
                    after,
                )
                .await
                .expect("window reaper runs");
            assert_eq!(routed, 1, "{case}");
        } else {
            let (status, body) = confirm(&f, &f.seller.token, order_id).await;
            assert_eq!(status, StatusCode::OK, "{case}: {body}");
        }

        let [first, second] = others;
        for poll in [1, 2] {
            poll_now(&f.app, after + Duration::minutes(poll)).await;
            assert_eq!(
                with_operator(&pool, order_id).await,
                [second.clone(), first.clone()],
                "{case}"
            );
        }
    }
}

/// A payment that is no longer reported, with nothing else in its place, stays
/// the seller's decision: they see that it is gone and can still confirm it.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_payment_that_only_vanished_can_be_confirmed(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    for paid_on in ["BTC", "USDT"] {
        let active = active_order(&f).await;
        let order_id = &active.order.order_id;
        let txid = if paid_on == "BTC" {
            report_nth_bitcoin(&f, &active, 1, 1, true);
            bitcoin_txid(1)
        } else {
            report_paid_by_the_transfer_for(&f, &active, &active);
            transfer_for(&active)
        };
        assert_eq!(poll_now(&f.app, at(1)).await, 1, "{paid_on}");
        let nothing = nothing_observed(active.invoice, active.deadline);
        f.paykit.set_marketplace_status(active.invoice, nothing);
        poll_now(&f.app, at(2)).await;
        assert_eq!(
            stored_observation(&pool, order_id).await["disappeared"],
            json!(true),
            "{paid_on}"
        );
        let (status, body) = confirm(&f, &f.seller.token, order_id).await;
        assert_eq!(status, StatusCode::OK, "{paid_on}: {body}");
        assert_eq!(
            body["confirmation"]["confirmed_txid"],
            json!(txid),
            "{paid_on}"
        );
    }
}

/// Paykit says that the transfer an order waits with has paid for something that
/// this service doesn't know. The seller can't confirm it until Paykit credits it
/// to the order again.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_transfer_used_elsewhere_cannot_be_confirmed(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    let order_id = &active.order.order_id;
    report_paid_by_the_transfer_for(&f, &active, &active);
    assert_eq!(poll_now(&f.app, at(1)).await, 1);

    let mut leg = not_credited_leg("used_elsewhere", false);
    leg["tx_hash"] = json!(transfer_for(&active));
    let used = mismatched_usdt_status(&active, leg);
    let nothing = nothing_observed(active.invoice, active.deadline);
    let mut leg = usdt_leg(0, true, true, false);
    leg["tx_hash"] = json!(transfer_for(&active));
    let mut no_block = mismatched_usdt_status(&active, leg);
    no_block["payment_state"] = json!("detected");
    let mut leg = not_credited_leg("late", false);
    leg["tx_hash"] = json!(transfer_for(&active));
    let late = mismatched_usdt_status(&active, leg);
    for (poll, status) in [(2, used), (3, nothing), (4, no_block), (5, late)] {
        f.paykit.set_marketplace_status(active.invoice, status);
        poll_now(&f.app, at(poll)).await;
        assert_gone_cannot_be_confirmed(&f, order_id).await;
        let stored = stored_observation(&pool, order_id).await;
        assert_eq!(stored["used_elsewhere"], json!(true), "poll {poll}");
        if poll == 4 {
            assert_eq!(stored["confirmations"], json!(0));
        }
    }

    report_paid_by_the_transfer_for(&f, &active, &active);
    poll_now(&f.app, at(6)).await;
    let (status, body) = confirm(&f, &f.seller.token, order_id).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

/// The transfer seen beside the Bitcoin that the seller decides about has paid
/// for something else since. No operator gets it, and it pays the other order.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_noted_transfer_that_was_used_elsewhere_reaches_no_operator(pool: PgPool) {
    for confirmed_first in [false, true] {
        let case = format!("confirmed first {confirmed_first}");
        let f = seller_fixture(pool.clone()).await;
        let active = active_order(&f).await;
        let order_id = &active.order.order_id;
        let report = |not_credited: Option<&str>| {
            let leg = not_credited.map(|reason| {
                let mut leg = not_credited_leg(reason, false);
                leg["tx_hash"] = json!(transfer_for(&active));
                leg
            });
            let status = bitcoin_beside(&active, leg, "BTC");
            f.paykit.set_marketplace_status(active.invoice, status);
        };
        report(None);
        assert_eq!(poll_now(&f.app, at(1)).await, 1, "{case}");
        report(Some("late"));
        poll_now(&f.app, at(2)).await;
        let noted = &stored_observation(&pool, order_id).await["other_rail_seen"];
        assert_eq!(noted.as_array().map(Vec::len), Some(1), "{case}");

        if confirmed_first {
            let (status, body) = confirm(&f, &f.seller.token, order_id).await;
            assert_eq!(status, StatusCode::OK, "{case}: {body}");
        }
        report(Some("used_elsewhere"));
        poll_now(&f.app, at(3)).await;
        if !confirmed_first {
            let (status, body) = confirm(&f, &f.seller.token, order_id).await;
            assert_eq!(status, StatusCode::OK, "{case}: {body}");
            poll_now(&f.app, at(4)).await;
        }
        assert_eq!(held_attempts(&pool, order_id).await, [], "{case}");

        let other = active_order(&f).await;
        report_paid_by_the_transfer_for(&f, &active, &other);
        poll_now(&f.app, at(5)).await;
        assert_eq!(
            facts(&pool, &other.order.order_id)
                .await
                .paykit_request_state
                .as_deref(),
            Some("awaiting_seller_confirmation"),
            "{case}"
        );
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn bitcoin_gone_when_its_review_ends_reaches_an_operator(pool: PgPool) {
    bitcoin_without_its_block_when_its_review_ends(pool, None, true).await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn bitcoin_back_in_no_block_when_its_review_ends_reaches_an_operator(pool: PgPool) {
    bitcoin_without_its_block_when_its_review_ends(pool, Some("detected"), true).await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn short_bitcoin_back_in_no_block_when_its_review_ends_reaches_an_operator(pool: PgPool) {
    bitcoin_without_its_block_when_its_review_ends(pool, Some("undetected"), true).await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn bitcoin_beside_another_that_paid_the_order_can_be_refunded(pool: PgPool) {
    bitcoin_without_its_block_when_its_review_ends(pool, None, false).await;
}

/// Bitcoin seen in a block beside a transfer is in none when the transfer turns
/// out to have paid another order, which ends the review. Paykit still names it
/// with this payment state (`undetected` if it is short), or not at all. An operator gets it to look for. It
/// still pays the order when it `comes_back`, and can't be refunded then. If
/// another payment pays the order, it can, whatever becomes of the order.
async fn bitcoin_without_its_block_when_its_review_ends(
    pool: PgPool,
    named_as: Option<&str>,
    comes_back: bool,
) {
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    let order_id = &active.order.order_id;
    report_paid_by_the_transfer_for(&f, &active, &active);
    assert_eq!(poll_now(&f.app, at(1)).await, 1);
    let is_short = named_as == Some("undetected");
    let mut in_block = bitcoin_beside(&active, None, "BTC");
    if is_short {
        in_block["bitcoin"] = bitcoin_leg(3, false);
        in_block["paid_asset"] = Value::Null;
    }
    f.paykit
        .set_marketplace_status(active.invoice, in_block.clone());
    poll_now(&f.app, at(2)).await;
    report_late_transfer(&f, &active, Some(PAYMENT_ADDRESS));
    poll_now(&f.app, at(3)).await;

    let over = at(1) + Duration::hours(25);
    let routed = marketplace_service::bitcoin_review::route_due_seller_confirmation_windows(
        &f.app.state,
        over,
    )
    .await
    .expect("window reaper runs");
    assert_eq!(routed, 1);
    // The other order is polled first, so that the transfer counts for it.
    sqlx::query("UPDATE orders SET paykit_last_checked_at = $2 WHERE id = $1")
        .bind(uuid(order_id))
        .bind(over + Duration::minutes(5))
        .execute(&pool)
        .await
        .expect("checked");
    let second = active_order(&f).await;
    report_paid_by_the_transfer_for(&f, &active, &second);
    assert_eq!(poll_now(&f.app, over + Duration::minutes(1)).await, 1);

    let mut without_block = nothing_observed(active.invoice, active.deadline);
    if let Some(payment_state) = named_as {
        without_block["payment_state"] = json!(payment_state);
        without_block["bitcoin"] = bitcoin_leg(0, !is_short);
    }
    f.paykit
        .set_marketplace_status(active.invoice, without_block);
    poll_now(&f.app, over + Duration::minutes(10)).await;
    let held = [("needs_review".into(), Some("detected_unconfirmed".into()))];
    assert_eq!(held_attempts(&pool, order_id).await, held);
    let txid: Option<String> = sqlx::query_scalar(
        "SELECT observation->'observation'->>'txid' FROM paykit_superseded_attempts \
         WHERE order_id = $1",
    )
    .bind(uuid(order_id))
    .fetch_one(&pool)
    .await
    .expect("entry");
    assert_eq!(txid.as_deref(), Some(BTC_TXID));
    assert_eq!(
        payment_row(&pool, order_id).await.0,
        "awaiting_entitlement",
        "the review has ended"
    );
    close_review(&f, &active, ReviewOutcome::Refunded)
        .await
        .expect_err("the payment can still pay the order");
    if is_short {
        return;
    }

    let paid_with = if comes_back {
        f.paykit.set_marketplace_status(active.invoice, in_block);
        BTC_TXID.to_owned()
    } else {
        report_nth_bitcoin(&f, &active, 2, 1, true);
        bitcoin_txid(2)
    };
    poll_now(&f.app, over + Duration::minutes(15)).await;
    let (status, body) = confirm(&f, &f.seller.token, order_id).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["confirmation"]["confirmed_txid"], json!(paid_with));
    poll_now(&f.app, over + Duration::minutes(20)).await;
    assert_eq!(held_attempts(&pool, order_id).await, held);
    if !comes_back {
        for state in [
            "paid",
            "ready_for_pickup",
            "processing",
            "shipped",
            "delivered",
            "completed",
            "cancel_requested",
            "cancelled",
            "return_requested",
            "return_approved",
            "return_received",
            "refunded_external",
            "closed",
        ] {
            sqlx::query("UPDATE orders SET state = $2 WHERE id = $1")
                .bind(uuid(order_id))
                .bind(state)
                .execute(&pool)
                .await
                .expect("order state");
            let refunded = close_review(&f, &active, ReviewOutcome::Refunded).await;
            assert!(refunded.expect("extra money can go back"), "{state}");
            sqlx::query(
                "UPDATE paykit_superseded_attempts SET state = 'needs_review', \
                 resolution_outcome = NULL, resolution_note = NULL, resolved_by = NULL, \
                 resolved_at = NULL WHERE order_id = $1",
            )
            .bind(uuid(order_id))
            .execute(&pool)
            .await
            .expect("open again");
        }
        return;
    }
    close_review(&f, &active, ReviewOutcome::Refunded)
        .await
        .expect_err("the payment paid the order");
    let dismissed = close_review(&f, &active, ReviewOutcome::Dismissed).await;
    assert!(dismissed.expect("the entry can be closed"));
}

/// A payment whose block was undone is seen in no block for a while. It still
/// had one: a payment that takes its place leaves it to an operator, and a short
/// one marks it as gone.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn bitcoin_seen_without_its_block_still_counts_as_mined(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    for right_amount in [true, false] {
        let case = format!("right amount {right_amount}");
        let active = active_order(&f).await;
        let order_id = &active.order.order_id;
        for (poll, confirmations) in [(1, 1), (2, 0), (3, 0)] {
            report_nth_bitcoin(&f, &active, 1, confirmations, true);
            poll_now(&f.app, at(poll)).await;
        }
        report_nth_bitcoin(&f, &active, 2, 1, right_amount);
        poll_now(&f.app, at(4)).await;
        let stored = stored_observation(&pool, order_id).await;
        let (shown, gone, held) = if right_amount {
            (2, false, 1)
        } else {
            (1, true, 2)
        };
        assert_eq!(
            (&stored["txid"], &stored["disappeared"]),
            (&json!(bitcoin_txid(shown)), &json!(gone)),
            "{case}"
        );
        assert_eq!(
            with_operator(&pool, order_id).await,
            [bitcoin_txid(held)],
            "{case}"
        );
    }
}

/// A report of USDT alone read before the order began to wait on Bitcoin. Paykit
/// doesn't name the transfer again, and an operator still gets it.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn usdt_in_a_slow_report_reaches_an_operator(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    let order_id = &active.order.order_id;
    report_paid_by_the_transfer_for(&f, &active, &active);
    poll_slowly(&f, active.invoice, at(1), async {
        let bitcoin = bitcoin_beside(&active, None, "BTC");
        f.paykit.set_marketplace_status(active.invoice, bitcoin);
        assert_eq!(poll_now(&f.app, at(2)).await, 1);
    })
    .await;
    assert_eq!(
        stored_observation(&pool, order_id).await["txid"],
        json!(BTC_TXID)
    );

    let (status, body) = confirm(&f, &f.seller.token, order_id).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    poll_now(&f.app, at(3)).await;
    assert_eq!(
        with_operator(&pool, order_id).await,
        [transfer_for(&active)]
    );
}

/// A poll that waits for the first of an order's two transfers holds no lock on
/// the second, whichever Paykit named first. Another order with both could
/// otherwise wait for this one for ever.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn transfers_beside_bitcoin_are_locked_in_one_order(pool: PgPool) {
    const LOCK: &str = "pg_advisory_xact_lock(hashtextextended('usdt-transfer|' || $1, 0))";
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    let order_id = &active.order.order_id;
    let mut transfers = [transfer_for(&active), second_transfer_for(&active)];
    transfers.sort();
    let [first, second] = transfers;
    let bitcoin = |leg| bitcoin_beside(&active, leg, "BTC");
    f.paykit
        .set_marketplace_status(active.invoice, bitcoin(None));
    assert_eq!(poll_now(&f.app, at(1)).await, 1);
    for (poll, transfer) in [(2, &second), (3, &first)] {
        let mut leg = usdt_leg(1, true, true, true);
        leg["tx_hash"] = json!(transfer);
        f.paykit
            .set_marketplace_status(active.invoice, bitcoin(Some(leg)));
        poll_now(&f.app, at(poll)).await;
    }
    f.paykit
        .set_marketplace_status(active.invoice, bitcoin(None));
    let (status, body) = confirm(&f, &f.seller.token, order_id).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let mut other = pool.begin().await.expect("transaction");
    sqlx::query(&format!("SELECT {LOCK}"))
        .bind(&first)
        .execute(&mut *other)
        .await
        .expect("the first transfer's lock");
    let meanwhile = async {
        loop {
            let waits: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' \
                 AND NOT granted AND database = \
                     (SELECT oid FROM pg_database WHERE datname = current_database()))",
            )
            .fetch_one(&mut *other)
            .await
            .expect("locks");
            if waits {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        let free: bool = sqlx::query_scalar(&format!("SELECT pg_try_{}", &LOCK[3..]))
            .bind(&second)
            .fetch_one(&mut *other)
            .await
            .expect("the second transfer's lock");
        other.rollback().await.expect("rollback");
        free
    };
    let (_, free) = in_time(Box::pin(async {
        tokio::join!(poll_now(&f.app, at(4)), meanwhile)
    }))
    .await;
    assert!(free, "the poll holds the second transfer already");
    assert_eq!(with_operator(&pool, order_id).await, [first, second]);
}

/// A report of both payments read before the order began to wait for its seller
/// leaves it with the transfer it waits with. An operator gets the others.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_slow_report_of_both_rails_does_not_replace_what_the_seller_decides_about(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    for paid_first in ["BTC", "USDT"] {
        let active = active_order(&f).await;
        let order_id = &active.order.order_id;
        let leg = |tx_hash: String| {
            let mut leg = usdt_leg(1, true, true, true);
            leg["tx_hash"] = json!(tx_hash);
            leg
        };
        let other = leg(second_transfer_for(&active));
        f.paykit.set_marketplace_status(
            active.invoice,
            bitcoin_beside(&active, Some(other), paid_first),
        );
        poll_slowly(&f, active.invoice, at(1), async {
            let own = leg(transfer_for(&active));
            f.paykit.set_marketplace_status(
                active.invoice,
                usdt_status(active.invoice, active.deadline, own),
            );
            assert_eq!(poll_now(&f.app, at(2)).await, 1, "{paid_first}");
        })
        .await;
        assert_eq!(
            facts(&pool, order_id).await.paykit_request_state.as_deref(),
            Some("awaiting_seller_confirmation"),
            "{paid_first}"
        );
        assert_eq!(
            stored_observation(&pool, order_id).await["txid"],
            json!(transfer_for(&active)),
            "{paid_first}"
        );
        assert_eq!(
            with_operator(&pool, order_id).await,
            [second_transfer_for(&active)],
            "{paid_first}"
        );

        let (status, body) = confirm(&f, &f.seller.token, order_id).await;
        assert_eq!(status, StatusCode::OK, "{paid_first}: {body}");
        poll_now(&f.app, at(3)).await;
        assert_eq!(
            with_operator(&pool, order_id).await,
            [BTC_TXID.to_owned(), second_transfer_for(&active)],
            "{paid_first}"
        );
    }
}

/// Each Bitcoin payment in a block beside the USDT that paid an order is one of
/// its own, and an operator gets it once.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn every_bitcoin_payment_beside_a_paid_order_reaches_an_operator_once(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = &active.order.order_id;
    let leg = usdt_leg(1, true, true, true);
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(active.invoice, active.deadline, leg.clone()),
    );
    poll_now(&f.app, at(1)).await;
    assert_eq!(facts(&pool, order_id).await.state, "paid");

    let (first, second) = (bitcoin_txid(1), bitcoin_txid(2));
    for (poll, n, confirmations, held) in [
        (2, 1, 1, vec![&first]),
        (3, 1, 2, vec![&first]),
        (4, 2, 0, vec![&first]),
        (5, 2, 1, vec![&second, &first]),
        (6, 1, 5, vec![&second, &first]),
    ] {
        let mut report = bitcoin_beside(&active, Some(leg.clone()), "USDT");
        report["bitcoin"]["txid"] = json!(bitcoin_txid(n));
        report["bitcoin"]["confirmations"] = json!(confirmations);
        f.paykit.set_marketplace_status(active.invoice, report);
        poll_now(&f.app, at(poll)).await;
        assert_eq!(
            with_operator(&pool, order_id)
                .await
                .iter()
                .collect::<Vec<_>>(),
            held,
            "poll {poll}"
        );
    }
    assert_eq!(facts(&pool, order_id).await.state, "paid");
}

/// The seller deals with both payments that a review names. Another Bitcoin
/// payment is an operator's.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn only_bitcoin_that_a_review_of_both_rails_does_not_name_reaches_an_operator(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    for paid_first in ["BTC", "USDT"] {
        for paid in [false, true] {
            let case = format!("{paid_first} first, paid {paid}");
            let mut leg = usdt_leg(1, true, true, true);
            let active = both_rails_in_review(&f, leg.clone(), Some(paid_first)).await;
            let order_id = &active.order.order_id;
            if paid {
                resolve_review(&f, order_id, "paid").await;
            }
            poll_now(&f.app, at(2)).await;
            assert_eq!(held_attempts(&pool, order_id).await, [], "{case}");

            leg["tx_hash"] = json!(transfer_for(&active));
            let mut report = bitcoin_beside(&active, Some(leg), paid_first);
            report["bitcoin"]["txid"] = json!(bitcoin_txid(2));
            f.paykit.set_marketplace_status(active.invoice, report);
            poll_now(&f.app, at(3)).await;
            assert_eq!(
                with_operator(&pool, order_id).await,
                [bitcoin_txid(2)],
                "{case}"
            );
        }
    }
}

/// A closed entry with no observation keeps who closed it and how.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn usdt_finality_keeps_the_resolution_of_an_entry_without_observation(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = paid_with_unfinal_usdt(&f).await;
    record_released_request(&pool, &active.order.order_id, "resolved").await;
    sqlx::query("UPDATE paykit_superseded_attempts SET observation = NULL")
        .execute(&pool)
        .await
        .expect("no observation");
    assert_eq!(escalate_after(&f, 8).await, 1);
    let held = review_queue(&f).await[0]
        .observation
        .clone()
        .expect("observation")["held_before"]
        .clone();
    assert_eq!(held["resolution_outcome"], json!("dismissed"));
    assert_eq!(held["resolution_note"], json!("dropped"));
    assert_eq!(held["resolved_by"], json!("operator"));
    assert_eq!(held["review_reason"], json!("detected_unconfirmed"));
}

/// The refund recorded for a second payment doesn't also close the finality
/// entry that took its place, however often it is sent.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_refund_sent_again_does_not_close_the_finality_entry(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = paid_with_unfinal_usdt(&f).await;
    report_second_payment(&f, &active).await;
    assert!(close_review(&f, &active, ReviewOutcome::Refunded)
        .await
        .expect("resolves"));
    assert_eq!(escalate_after(&f, 8).await, 1);

    close_review(&f, &active, ReviewOutcome::Refunded)
        .await
        .expect_err("the same refund again");
    assert_finality_entry_over_refund(&review_queue(&f).await);
    assert!(close_review(&f, &active, ReviewOutcome::Dismissed)
        .await
        .expect("finality alone can be dismissed"));
}

/// An answer to a listing closes only the entry as it was listed.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_answer_to_an_entry_that_changed_since_the_listing_is_refused(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let first = late_transfer_in_review(&f).await;
    let order_id = uuid(&first.order.order_id);
    let report = |transfer: String| {
        let mut leg = not_credited_leg("late", false);
        leg["tx_hash"] = json!(transfer);
        f.paykit
            .set_marketplace_status(first.invoice, mismatched_usdt_status(&first, leg));
    };
    report(second_transfer_for(&first));
    poll_now(&f.app, at(2)).await;
    let listed = review_queue(&f).await.remove(0);
    let newer = new_refund_hash();
    report(newer.clone());
    poll_now(&f.app, at(3)).await;

    let refund = format!("0x{}", "1".repeat(64));
    let answer = resolve_needs_review(
        &pool,
        ListedEntry {
            order_id,
            invoice_id: first.invoice,
            version: listed.version.clone(),
        },
        ReviewOutcome::Refunded,
        &refund,
        "operator",
        at(3),
    )
    .await;

    let waiting = review_queue(&f).await;
    assert_eq!(
        waiting.len(),
        1,
        "the newer transfer still waits: {answer:?}"
    );
    assert_eq!(
        waiting[0].observation.as_ref().expect("observation")["observation"]["txid"],
        json!(newer)
    );
    let refused = answer.expect_err("the entry changed");
    assert!(refused.to_string().contains("list again"), "{refused}");

    let answer_with = |version: String| {
        let (pool, refund, invoice) = (pool.clone(), refund.clone(), first.invoice);
        async move {
            let outcome = ReviewOutcome::Refunded;
            resolve_needs_review(
                &pool,
                ListedEntry {
                    order_id,
                    invoice_id: invoice,
                    version,
                },
                outcome,
                &refund,
                "op",
                at(3),
            )
            .await
        }
    };
    answer_with(String::new()).await.expect_err("no version");
    answer_with("0".repeat(16))
        .await
        .expect_err("another version");
    assert_eq!(review_queue(&f).await.len(), 1);
    assert!(answer_with(waiting[0].version.clone())
        .await
        .expect("the entry as listed now"));
    assert!(review_queue(&f).await.is_empty());
}

/// Retrying an earlier refund reference is refused for a reopened `second_rail`
/// entry as well as nested repeats deeper in `held_before`, while a fresh
/// refund reference closes each new payment cleanly.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_refund_sent_again_does_not_close_a_reopened_second_rail_or_nested_entry(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let first = late_transfer_in_review(&f).await;
    let order_id = uuid(&first.order.order_id);
    let transfers = [
        second_transfer_for(&first),
        new_refund_hash(),
        new_refund_hash(),
    ];
    let refs = [
        format!("0x{}", "1".repeat(64)),
        format!("0x{}", "2".repeat(64)),
        format!("0x{}", "3".repeat(64)),
    ];

    // First second_rail payment held and refunded with refs[0].
    let mut leg0 = not_credited_leg("late", false);
    leg0["tx_hash"] = json!(transfers[0]);
    f.paykit
        .set_marketplace_status(first.invoice, mismatched_usdt_status(&first, leg0));
    poll_now(&f.app, at(2)).await;
    assert!(resolve_needs_review(
        &pool,
        listed_entry(&pool, order_id, first.invoice).await,
        ReviewOutcome::Refunded,
        &refs[0],
        "operator",
        at(2),
    )
    .await
    .expect("first refund resolves"));

    // Second payment reopens the same row as status = "second_rail" with refs[0] in held_before.
    let mut leg1 = not_credited_leg("late", false);
    leg1["tx_hash"] = json!(transfers[1]);
    f.paykit
        .set_marketplace_status(first.invoice, mismatched_usdt_status(&first, leg1));
    poll_now(&f.app, at(3)).await;
    assert_eq!(review_queue(&f).await.len(), 1);
    assert_eq!(
        review_queue(&f).await[0].observation.as_ref().expect("obs")["status"],
        json!("second_rail")
    );

    // Repeating refs[0] (exact or uppercase hex) must fail and keep the entry open.
    resolve_needs_review(
        &pool,
        listed_entry(&pool, order_id, first.invoice).await,
        ReviewOutcome::Refunded,
        &refs[0],
        "operator",
        at(3),
    )
    .await
    .expect_err("retrying first refund on second_rail must fail");
    resolve_needs_review(
        &pool,
        listed_entry(&pool, order_id, first.invoice).await,
        ReviewOutcome::Refunded,
        &refs[0].to_uppercase(),
        "operator",
        at(3),
    )
    .await
    .expect_err("case-variant retry of first refund must fail");
    assert_eq!(review_queue(&f).await.len(), 1);

    // Fresh reference control: refs[1] resolves the second payment cleanly.
    assert!(resolve_needs_review(
        &pool,
        listed_entry(&pool, order_id, first.invoice).await,
        ReviewOutcome::Refunded,
        &refs[1],
        "operator",
        at(3),
    )
    .await
    .expect("fresh second refund resolves"));
    assert!(review_queue(&f).await.is_empty());

    // Third payment reopens the row again: refs[0] is now nested at held_before.observation.held_before.
    let mut leg2 = not_credited_leg("late", false);
    leg2["tx_hash"] = json!(transfers[2]);
    f.paykit
        .set_marketplace_status(first.invoice, mismatched_usdt_status(&first, leg2));
    poll_now(&f.app, at(4)).await;
    assert_eq!(review_queue(&f).await.len(), 1);

    // Both refs[0] (nested) and refs[1] (immediate) must be refused.
    for stale in [&refs[0], &refs[1]] {
        resolve_needs_review(
            &pool,
            listed_entry(&pool, order_id, first.invoice).await,
            ReviewOutcome::Refunded,
            stale,
            "operator",
            at(4),
        )
        .await
        .expect_err("nested stale refund reference must be refused");
    }
    assert_eq!(review_queue(&f).await.len(), 1);

    // Fresh reference control: refs[2] resolves the third payment cleanly.
    assert!(resolve_needs_review(
        &pool,
        listed_entry(&pool, order_id, first.invoice).await,
        ReviewOutcome::Refunded,
        &refs[2],
        "operator",
        at(4),
    )
    .await
    .expect("fresh third refund resolves"));
    assert!(review_queue(&f).await.is_empty());
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn two_finality_passes_at_once_report_once_and_raise_no_false_alert(pool: PgPool) {
    let (logs, _guard) = LogBuffer::capture();
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = paid_with_unfinal_usdt(&f).await;
    let (holder, pid) = hold_order_row(&pool, uuid(&active.order.order_id)).await;
    let (first, second, ()) = tokio::join!(escalate_after(&f, 8), escalate_after(&f, 8), async {
        let waiter = wait_until_blocked_by(&pool, &[pid], &[]).await;
        wait_until_blocked_by(&pool, &[pid, waiter], &[waiter]).await;
        holder.commit().await.expect("release");
    });
    assert_eq!(first + second, 1);
    let text = logs.text();
    assert!(
        !text.contains("usdt_finality_escalation_not_recorded"),
        "{text}"
    );
}

/// Another transfer of a request says nothing about the finality of the one
/// that paid the order. It goes to an operator.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn another_usdt_transfer_does_not_finalize_a_paid_order(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    let mut short = nothing_observed(active.invoice, active.deadline);
    short["usdt_arbitrum"] = usdt_leg(1, false, true, false);
    f.paykit.set_marketplace_status(active.invoice, short);
    poll_now(&f.app, at(1)).await;
    let paid = json!({ "outcome": "paid" });
    let key = Some(Uuid::new_v4());
    let (status, body) = resolve_call(&f.app, &f.seller.token, &order_id, key, &paid).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let other = format!("0x{}", "8".repeat(64));
    let mut leg = usdt_leg(9, true, true, true);
    leg["tx_hash"] = json!(other);
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(active.invoice, active.deadline, leg),
    );
    poll_now(&f.app, at(2)).await;

    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.payment_finality.as_deref(), Some("pending"));
    assert_eq!(with_operator(&pool, &order_id).await, [other]);
}

/// An order from before it named its transfer still becomes final.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_paid_order_that_names_no_transfer_still_becomes_final(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = paid_with_unfinal_usdt(&f).await;
    sqlx::query("UPDATE orders SET paykit_observation = paykit_observation - 'txid'")
        .execute(&pool)
        .await
        .expect("no transaction named");
    f.paykit.set_marketplace_status(
        active.invoice,
        usdt_status(
            active.invoice,
            active.deadline,
            usdt_leg(9, true, true, true),
        ),
    );
    poll_now(&f.app, at(2)).await;
    assert_eq!(
        facts(&pool, &active.order.order_id)
            .await
            .payment_finality
            .as_deref(),
        Some("final")
    );
}

/// Short, late Bitcoin beside it changes nothing about who confirms a USDT
/// transfer: the seller still does, and an operator gets the Bitcoin once.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn seller_confirmed_usdt_beside_short_bitcoin_still_waits_for_the_seller(pool: PgPool) {
    let f = seller_fixture(pool.clone()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    let mut report = short_bitcoin_mined_late(&active);
    report["usdt_arbitrum"] = usdt_leg(1, true, true, false);
    f.paykit.set_marketplace_status(active.invoice, report);
    poll_now(&f.app, at(1)).await;

    let stored = facts(&pool, &order_id).await;
    assert_eq!(stored.state, "pending_payment");
    assert_eq!(
        stored.paykit_request_state.as_deref(),
        Some("awaiting_seller_confirmation")
    );
    assert_eq!(stored.payment_asset.as_deref(), Some("USDT"));
    assert_eq!(stored.payment_finality.as_deref(), Some("pending"));
    assert_eq!(payment_confirmed_events(&pool, &order_id).await, 0);
    assert_eq!(with_operator(&pool, &order_id).await, [BTC_TXID]);
    poll_now(&f.app, at(2)).await;
    assert_eq!(with_operator(&pool, &order_id).await, [BTC_TXID]);
    assert_eq!(payment_confirmed_events(&pool, &order_id).await, 0);

    let (status, body) = confirm(&f, &f.seller.token, &order_id).await;
    assert_eq!(status, StatusCode::OK, "seller confirms: {body}");
    let stored = facts(&pool, &order_id).await;
    let (status, body) = execute(
        &f.app,
        &f.seller.token,
        &ship(&order_id, stored.revision, 31),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["reason"], json!("payment_not_final"));
    poll_now(&f.app, at(3)).await;
    assert_eq!(with_operator(&pool, &order_id).await, [BTC_TXID]);
}

/// A report without the amount of its USDT transfer is not read: nothing is
/// written, and a stored amount stays.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_usdt_report_without_an_amount_writes_nothing(pool: PgPool) {
    let f = fixture(pool.clone(), Setup::both()).await;
    let active = active_order(&f).await;
    let order_id = active.order.order_id.clone();
    for (n, amount) in [(1, None), (2, Some(Value::Null))] {
        let mut leg = usdt_leg(9, true, true, true);
        let fields = leg.as_object_mut().expect("leg");
        match amount {
            Some(null) => fields.insert("observed_amount".into(), null),
            None => fields.remove("observed_amount"),
        };
        f.paykit.set_marketplace_status(
            active.invoice,
            usdt_status(active.invoice, active.deadline, leg),
        );
        poll_now(&f.app, at(n)).await;
        let stored = facts(&pool, &order_id).await;
        assert_eq!(stored.state, "pending_payment");
        assert_eq!(stored.payment_asset, None);
        assert_eq!(stored.payment_finality, None);
        assert_eq!(
            payment_row(&pool, &order_id).await.0,
            "awaiting_entitlement"
        );
    }

    let paid = paid_with_unfinal_usdt(&f).await;
    let mut unnamed = usdt_leg(9, true, true, true);
    unnamed
        .as_object_mut()
        .expect("leg")
        .remove("observed_amount");
    f.paykit.set_marketplace_status(
        paid.invoice,
        usdt_status(paid.invoice, paid.deadline, unnamed),
    );
    poll_now(&f.app, at(3)).await;
    assert_eq!(
        observed_units(&pool, &paid.order.order_id).await,
        Some(TOTAL_USDT_UNITS as i64)
    );
    assert_eq!(
        facts(&pool, &paid.order.order_id)
            .await
            .payment_finality
            .as_deref(),
        Some("pending")
    );
}

async fn observed_units(pool: &PgPool, order_id: &str) -> Option<i64> {
    sqlx::query_scalar(
        "SELECT (paykit_observation->>'observed_units')::bigint FROM orders WHERE id = $1",
    )
    .bind(uuid(order_id))
    .fetch_one(pool)
    .await
    .expect("order row")
}

/// An order stored without the amount takes it from the first report that
/// names one. Another amount in the same transaction is then another transfer.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_stored_transfer_without_an_amount_takes_the_first_one_reported(pool: PgPool) {
    for (in_review, case_number) in [(false, "4"), (true, "5")] {
        let f = fixture(pool.clone(), Setup::both()).await;
        let active = active_order(&f).await;
        let order_id = active.order.order_id.clone();
        let tx_hash = format!("0x{}", case_number.repeat(64));
        let report = |confirmations: u32, units: u64, finalized: bool| {
            let mut leg = usdt_leg(confirmations, true, !in_review, finalized);
            leg["tx_hash"] = json!(tx_hash);
            leg["observed_amount"] = json!(units.to_string());
            leg["payment_address"] = json!(PAYMENT_ADDRESS);
            let mut status = usdt_status(active.invoice, active.deadline, leg);
            if in_review {
                status["paid_asset"] = Value::Null;
            }
            status
        };
        f.paykit
            .set_marketplace_status(active.invoice, report(1, TOTAL_USDT_UNITS, false));
        poll_now(&f.app, at(1)).await;
        sqlx::query(
            "UPDATE orders SET paykit_observation = paykit_observation - 'observed_units' \
             WHERE id = $1",
        )
        .bind(uuid(&order_id))
        .execute(&pool)
        .await
        .expect("stored without the amount");

        f.paykit
            .set_marketplace_status(active.invoice, report(2, TOTAL_USDT_UNITS, false));
        poll_now(&f.app, at(2)).await;
        assert_eq!(
            observed_units(&pool, &order_id).await,
            Some(TOTAL_USDT_UNITS as i64),
            "in review: {in_review}"
        );
        assert!(
            with_operator(&pool, &order_id).await.is_empty(),
            "in review: {in_review}"
        );

        let mut other = report(9, TOTAL_USDT_UNITS + 10_000, true);
        other["usdt_arbitrum"]["payment_address"] = Value::Null;
        f.paykit.set_marketplace_status(active.invoice, other);
        poll_now(&f.app, at(3)).await;
        assert_eq!(
            observed_units(&pool, &order_id).await,
            Some(TOTAL_USDT_UNITS as i64),
            "in review: {in_review}"
        );
        let stored = facts(&pool, &order_id).await;
        assert_eq!(stored.payment_finality.as_deref(), Some("pending"));
        let view = read_order(&f, &f.buyer.token, &order_id).await;
        assert_eq!(view["payment_address"], json!(PAYMENT_ADDRESS));
        assert_eq!(
            with_operator(&pool, &order_id).await,
            std::slice::from_ref(&tx_hash)
        );
    }
}
