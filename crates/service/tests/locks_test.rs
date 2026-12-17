//! Server-side Locks verification (plan task 4.5, ADR-0019 §7/§8).
//!
//! The lifecycle lookup is driven by a programmable fake so no live Lock
//! Server is required; the fake exercises completed, pending, in-progress,
//! failed, expired, not-found, unavailable, late, and duplicate outcomes.
//! Nothing here fakes verification semantics: the worker under test is the
//! production code path, and no client claim ever advances a payment.

mod common;

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use axum::http::StatusCode;
use marketplace_domain::commands::{LOCKS_CONTENT_LOCK_PREFIX, UPSTREAM_LOCKS_CONTENT_LOCK_PREFIX};
use marketplace_service::clock::{AdjustableClock, Clock};
use marketplace_service::config::Config;
use marketplace_service::homeserver::{HomeserverFetchOutcome, HomeserverListingClient};
use marketplace_service::http::build_router;
use marketplace_service::locks::{
    LocksClientBinding, LocksLookupOutcome, LocksRuntime, LocksTaskStatus,
    REGISTRATION_GRACE_SECONDS,
};
use marketplace_service::workers::{self, run_once, try_acquire_lease};
use marketplace_service::AppState;
use serde_json::{json, Value};
use sqlx::{Connection, PgConnection, PgPool};
use uuid::Uuid;

use common::{
    as_digital_checkout, as_digital_locks_listing, checkout_command_with_id, count,
    create_pending_locks_order, execute, lock_document_for, lock_resource_for,
    lock_resource_for_payment, new_actor, payment_command, register_command,
    register_listing_command, register_locks_command, send, test_app, test_app_with_locks,
    test_locks_keys, FakeLocksClient, PendingOrder, TestActor, TestApp, TEST_BUNDLE_ID,
    TEST_LOCK_ID,
};

/// A content-lock homeserver double serving exactly the documents the test
/// scripts, keyed by `(creator, content path)`, and the listing records
/// registered through the command mirror; every other fetch is a clean
/// not-found. It exists so identity-validation negatives can serve tampered
/// or foreign documents at the seller-authoritative resource path.
struct ScriptedLocksHomeserver {
    documents: HashMap<(String, String), Value>,
}

impl HomeserverListingClient for ScriptedLocksHomeserver {
    fn fetch_listing<'a>(
        &'a self,
        seller_pubky: &'a str,
        listing_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = HomeserverFetchOutcome> + Send + 'a>> {
        common::CommandMirrorHomeserver.fetch_listing(seller_pubky, listing_id)
    }

    fn fetch_drop<'a>(
        &'a self,
        _seller_pubky: &'a str,
        _drop_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = HomeserverFetchOutcome> + Send + 'a>> {
        Box::pin(async { HomeserverFetchOutcome::NotFound })
    }

    fn fetch_content_lock<'a>(
        &'a self,
        creator_pubky: &'a str,
        content_path: &'a str,
    ) -> Pin<Box<dyn Future<Output = HomeserverFetchOutcome> + Send + 'a>> {
        Box::pin(async move {
            match self
                .documents
                .get(&(creator_pubky.to_string(), content_path.to_string()))
            {
                Some(document) => HomeserverFetchOutcome::Found(document.clone()),
                None => HomeserverFetchOutcome::NotFound,
            }
        })
    }
}

/// A Locks-enabled test app whose homeserver serves the scripted
/// content-lock documents and nothing else.
async fn test_app_with_lock_documents(
    pool: PgPool,
    documents: HashMap<(String, String), Value>,
) -> TestApp {
    test_app_with_homeserver(pool, Arc::new(ScriptedLocksHomeserver { documents })).await
}

/// A homeserver double that serves seller listing records from an
/// interior-mutable map — so `listing.sync` can heal a post-checkout lock
/// change through the real sync path — AND the fixture content-lock
/// documents, so prepare can fetch them.
#[derive(Default)]
struct SyncableLocksHomeserver {
    records: Mutex<HashMap<(String, String), Value>>,
}

impl SyncableLocksHomeserver {
    fn put_record(&self, seller_pubky: &str, listing_id: &str, mut record: Value) {
        record["recordType"] = json!("listing");
        record["schemaVersion"] = json!(1);
        record["ownerPubky"] = json!(seller_pubky);
        record["listingId"] = json!(listing_id);
        self.records
            .lock()
            .expect("records lock")
            .insert((seller_pubky.to_string(), listing_id.to_string()), record);
    }
}

impl HomeserverListingClient for SyncableLocksHomeserver {
    fn fetch_listing<'a>(
        &'a self,
        seller_pubky: &'a str,
        listing_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = HomeserverFetchOutcome> + Send + 'a>> {
        Box::pin(async move {
            match self
                .records
                .lock()
                .expect("records lock")
                .get(&(seller_pubky.to_string(), listing_id.to_string()))
            {
                Some(record) => HomeserverFetchOutcome::Found(record.clone()),
                None => HomeserverFetchOutcome::NotFound,
            }
        })
    }

    fn fetch_drop<'a>(
        &'a self,
        _seller_pubky: &'a str,
        _drop_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = HomeserverFetchOutcome> + Send + 'a>> {
        Box::pin(async { HomeserverFetchOutcome::NotFound })
    }

    fn fetch_content_lock<'a>(
        &'a self,
        creator_pubky: &'a str,
        content_path: &'a str,
    ) -> Pin<Box<dyn Future<Output = HomeserverFetchOutcome> + Send + 'a>> {
        Box::pin(async move {
            for (amount, asset) in [(13_700, "USD"), (12_500, "USD"), (25_000, "USD")] {
                let resource = lock_resource_for_payment(creator_pubky, amount, asset);
                if resource.strip_prefix(creator_pubky) == Some(content_path) {
                    return HomeserverFetchOutcome::Found(lock_document_for(
                        creator_pubky,
                        amount,
                        asset,
                    ));
                }
            }
            HomeserverFetchOutcome::NotFound
        })
    }
}

/// A canonical camelCase listing record carrying a `digitalLock`, mirroring
/// the registered fixture listing (same revision, price, and quantity; a
/// Locks listing is digital, so shipping is folded into the price) so an equal-revision sync heals exactly the lock fields.
fn listing_record_with_lock(revision: i64, policy_uri: &str) -> Value {
    json!({
        "recordType": "listing",
        "schemaVersion": 1,
        "title": "Winter boots",
        "revision": revision,
        "location": { "countryCode": "US", "region": null },
        "media": [{
            "id": "media_01",
            "type": "image",
            "mimeType": "image/jpeg",
            "contentHash": "a".repeat(64),
            "byteSize": 999_533,
        }],
        "variants": [{
            "id": "variant_0",
            "enabled": true,
            "quantity": 1,
            "sku": null,
            "priceOverride": null,
        }],
        "fulfillmentMethods": ["digital"],
        "shippingOptions": [],
        "sale": {
            "acceptsOffers": true,
            "format": "fixed_price",
            "unitPrice": { "amountMinor": 13_700, "currency": "USD", "exponent": 2 },
        },
        "digitalLock": { "policyUri": policy_uri, "criterionId": "paykit" },
    })
}

async fn test_app_with_homeserver(
    pool: PgPool,
    homeserver: Arc<dyn HomeserverListingClient>,
) -> TestApp {
    let now: chrono::DateTime<chrono::Utc> = common::NOW.parse().expect("timestamp");
    let clock = Arc::new(AdjustableClock::new(now));
    let locks = Arc::new(LocksRuntime {
        keys: test_locks_keys(),
        client: Arc::new(FakeLocksClient::default()),
    });
    let state = AppState::new(pool.clone(), clock.clone(), Config::for_tests())
        .with_locks(Some(locks))
        .with_homeserver(Some(homeserver));
    TestApp {
        router: build_router(state.clone()),
        pool,
        clock,
        state,
    }
}

/// A checkout envelope for the shared fixture listing at a known server
/// revision (each payment hold bumps it).
fn checkout_at_listing_revision(seller_pubky: &str, command_id: &str, revision: i64) -> Value {
    let mut checkout = as_digital_checkout(checkout_command_with_id(seller_pubky, command_id));
    checkout["payload"]["lines"][0]["expected_revision"] = json!(revision);
    checkout
}

/// The recorded binding outcomes for one payment, as a sorted multiset.
async fn binding_outcomes(pool: &PgPool, payment_id: &str) -> Vec<String> {
    let mut outcomes: Vec<(String,)> = sqlx::query_as(
        "SELECT outcome FROM payment_locks_binding_outcomes WHERE payment_id = $1::uuid",
    )
    .bind(payment_id)
    .fetch_all(pool)
    .await
    .expect("binding outcomes listed");
    outcomes.sort();
    outcomes.into_iter().map(|(outcome,)| outcome).collect()
}

/// A second canonical bundle id, distinct from [`TEST_BUNDLE_ID`].
const OTHER_BUNDLE_ID: &str = "111G40R40M30E209185GR38E1W";

async fn register_locks(
    app: &TestApp,
    buyer_token: &str,
    order: &PendingOrder,
    seller_pubky: &str,
) -> Value {
    let prepare = payment_command(&order.payment_id, 1, "prepare_locks", 0, 90);
    let mut prepare = prepare;
    prepare["kind"] = json!("payment.prepare_locks");
    prepare["payload"] = json!({ "payment_id": order.payment_id });
    let (status, body) = execute(app, buyer_token, &prepare).await;
    assert_eq!(status, StatusCode::OK, "preparation failed: {body}");
    let (status, body) = execute(
        app,
        buyer_token,
        &register_locks_command(
            &order.payment_id,
            2,
            TEST_BUNDLE_ID,
            &lock_resource_for(seller_pubky),
            1,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "registration failed: {body}");
    body
}

async fn payment_state(pool: &PgPool, payment_id: &str) -> (String, String, i64) {
    let (state, adapter, revision): (String, String, i64) =
        sqlx::query_as("SELECT state, adapter, revision FROM payments WHERE id = $1::uuid")
            .bind(payment_id)
            .fetch_one(pool)
            .await
            .expect("payment row exists");
    (state, adapter, revision)
}

async fn order_state(pool: &PgPool, order_id: &str) -> String {
    let (state,): (String,) = sqlx::query_as("SELECT state FROM orders WHERE id = $1::uuid")
        .bind(order_id)
        .fetch_one(pool)
        .await
        .expect("order row exists");
    state
}

// A prepared-but-never-registered row is invisible to the lifecycle claim:
// a worker pass between prepare and register completes without error,
// performs no lookup and no claim stamp for the prepared row, and still
// processes other registered rows; attaching afterwards resumes ordinary
// polling for the prepared payment.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_prepared_row_survives_a_worker_pass_untouched(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;

    // Two units so the buyer holds two payments: one stays prepared-only,
    // the other registers and completes during the interleaved pass.
    let mut listing = register_command(&seller.pubky, 2);
    listing["payload"]["digital_lock"] = json!({
        "policyUri": lock_resource_for(&seller.pubky),
        "criterionId": "paykit",
    });
    as_digital_locks_listing(&mut listing);
    let (status, body) = execute(&app, &seller.token, &listing).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let mut payments = Vec::new();
    for command_id in [
        "00000000-0000-4000-8000-000000000100",
        "00000000-0000-4000-8000-000000000101",
    ] {
        let (status, checkout) = execute(
            &app,
            &buyer.token,
            &checkout_at_listing_revision(&seller.pubky, command_id, 1),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{checkout}");
        payments.push(
            checkout["result"]["payments"][0]["id"]
                .as_str()
                .expect("payment id")
                .to_string(),
        );
    }
    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::prepare_locks_command(&payments[0], 80),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "first preparation: {body}");
    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::prepare_locks_command(&payments[1], 81),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "second preparation: {body}");
    let (status, body) = execute(
        &app,
        &buyer.token,
        &register_locks_command(
            &payments[1],
            2,
            TEST_BUNDLE_ID,
            &lock_resource_for(&seller.pubky),
            82,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "registration: {body}");
    fake.complete_matching(&app.pool, TEST_BUNDLE_ID, &payments[1])
        .await;

    // The interleaved pass: the prepared row must not be claimed, and the
    // batch must not fail because of it.
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass completes with a prepared row present");
    assert_eq!(summary.locks_completions_applied, 1);
    assert_eq!(
        fake.lookups(),
        vec![(seller.pubky.clone(), TEST_BUNDLE_ID.to_string())],
        "only the registered correlation is looked up"
    );
    let (preparation_state, last_checked_at): (String, Option<chrono::DateTime<chrono::Utc>>) =
        sqlx::query_as(
            "SELECT preparation_state, last_checked_at FROM payment_locks_correlations \
             WHERE payment_id = $1::uuid",
        )
        .bind(&payments[0])
        .fetch_one(&app.pool)
        .await
        .expect("prepared correlation exists");
    assert_eq!(preparation_state, "prepared");
    assert!(
        last_checked_at.is_none(),
        "a prepared row is never claim-stamped"
    );
    let (state, _, _) = payment_state(&app.pool, &payments[1]).await;
    assert_eq!(state, "confirmed", "the registered row was processed");

    // Attaching afterwards resumes ordinary polling for the first payment.
    let (status, body) = execute(
        &app,
        &buyer.token,
        &register_locks_command(
            &payments[0],
            2,
            OTHER_BUNDLE_ID,
            &lock_resource_for(&seller.pubky),
            83,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "late registration: {body}");
    app.clock.advance_seconds(31);
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.locks_completions_applied, 0);
    assert_eq!(
        fake.lookups(),
        vec![
            (seller.pubky.clone(), TEST_BUNDLE_ID.to_string()),
            (seller.pubky.clone(), OTHER_BUNDLE_ID.to_string()),
        ],
        "the newly registered correlation polls normally"
    );
}

// Receiver-clock eligibility at attachment: once the prepared window plus
// the registration grace has elapsed on the service clock, registration is
// refused with a static INVALID_STATE even when the expiry sweep has not run
// yet; the sweep then terminalises the preparation (payment expired, order
// cancelled, hold restocked).
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn registration_past_the_registration_grace_before_the_sweep_is_refused(pool: PgPool) {
    let (app, _fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::prepare_locks_command(&order.payment_id, 90),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "preparation: {body}");

    // The receiver clock reaches the end of the prepared hold without a
    // sweep: attachment must refuse, never confirm later.
    app.clock
        .advance_seconds(3_600 + REGISTRATION_GRACE_SECONDS);
    let (status, body) = execute(
        &app,
        &buyer.token,
        &register_locks_command(
            &order.payment_id,
            2,
            TEST_BUNDLE_ID,
            &lock_resource_for(&seller.pubky),
            91,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
    assert_eq!(
        body["error"]["message"],
        json!("The Locks preparation has expired.")
    );
    let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(
        state, "awaiting_entitlement",
        "a refused registration advances nothing"
    );
    assert_eq!(
        count(
            &app.pool,
            "SELECT COUNT(*) FROM events WHERE kind = 'payment.locks_registered'"
        )
        .await,
        0
    );
    let (preparation_state, bundle): (String, Option<Vec<u8>>) = sqlx::query_as(
        "SELECT preparation_state, bundle_id_ciphertext FROM payment_locks_correlations",
    )
    .fetch_one(&app.pool)
    .await
    .expect("correlation row exists");
    assert_eq!(preparation_state, "prepared");
    assert!(bundle.is_none());

    // The sweep then terminalises the preparation on marketplace time.
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.payment_windows_expired, 1);
    let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(state, "expired");
    assert_eq!(order_state(&app.pool, &order.order_id).await, "cancelled");

    // Registration stays refused after the sweep (the payment is terminal).
    let (status, body) = execute(
        &app,
        &buyer.token,
        &register_locks_command(
            &order.payment_id,
            3,
            TEST_BUNDLE_ID,
            &lock_resource_for(&seller.pubky),
            92,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
}

// The buyer may already have submitted the proof bundle for a prepared
// payment (its registration not yet sent, or its reply lost), so the cancel
// is refused while the preparation is held. Past the grace the cancel ends
// the payment with the order, and attachment is refused.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn registration_after_order_cancellation_is_refused(pool: PgPool) {
    let (app, _fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::prepare_locks_command(&order.payment_id, 95),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "preparation: {body}");

    let (status, body) = request_cancel(&app, &buyer, &order, 96).await;
    assert_refused_as_live(status, &body);
    app.clock
        .advance_seconds(3_600 + REGISTRATION_GRACE_SECONDS);
    let (status, body) = request_cancel(&app, &buyer, &order, 98).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(order_state(&app.pool, &order.order_id).await, "cancelled");
    let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(state, "expired", "the cancel ends the Locks payment");

    let (status, body) = execute(
        &app,
        &buyer.token,
        &register_locks_command(
            &order.payment_id,
            3,
            TEST_BUNDLE_ID,
            &lock_resource_for(&seller.pubky),
            97,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
    assert_eq!(
        body["error"]["message"],
        json!("Only a payment awaiting entitlement can register a Locks correlation.")
    );
    let (preparation_state, bundle): (String, Option<Vec<u8>>) = sqlx::query_as(
        "SELECT preparation_state, bundle_id_ciphertext FROM payment_locks_correlations",
    )
    .fetch_one(&app.pool)
    .await
    .expect("correlation row exists");
    assert_eq!(preparation_state, "prepared");
    assert!(bundle.is_none());
}

// An order that no longer holds exactly the prepared window refuses
// attachment even though its payment is still awaiting entitlement.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn registration_refuses_an_order_that_lost_the_prepared_hold(pool: PgPool) {
    let (app, _fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::prepare_locks_command(&order.payment_id, 99),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "preparation: {body}");
    sqlx::query("UPDATE orders SET stock_held = false WHERE id = $1::uuid")
        .bind(&order.order_id)
        .execute(&app.pool)
        .await
        .expect("hold flag cleared");

    let (status, body) = execute(
        &app,
        &buyer.token,
        &register_locks_command(
            &order.payment_id,
            2,
            TEST_BUNDLE_ID,
            &lock_resource_for(&seller.pubky),
            100,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
    assert_eq!(
        body["error"]["message"],
        json!("The order no longer holds the prepared Locks payment window.")
    );
}

// A prepared payment whose registration has not landed is held for the
// registration grace past the window: the buyer's wallet may already hold
// the Paykit request for a bundle the service has not been told about,
// because the bundle is submitted to the Lock Server before
// `payment.register_locks`. Neither the window sweep nor the buyer's cancel
// releases the unit; the preparation still replays and registers after the
// window, and the completion confirms the order.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_prepared_payment_is_held_past_the_window_and_still_registers(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let rival = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::prepare_locks_command(&order.payment_id, 101),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "preparation: {body}");
    let reference = body["result"]["client_reference"]
        .as_str()
        .expect("reference")
        .to_string();

    app.clock.advance_seconds(3_601);
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(
        summary.payment_windows_expired, 0,
        "a prepared payment is not swept at the window"
    );
    assert_eq!(
        order_state(&app.pool, &order.order_id).await,
        "pending_payment"
    );
    assert_eq!(listing_quantities(&app.pool).await, (0, 1, 0));
    let (status, body) = request_cancel(&app, &buyer, &order, 102).await;
    assert_refused_as_live(status, &body);
    let (status, body) = execute(
        &app,
        &rival.token,
        &checkout_at_listing_revision(&seller.pubky, "00000000-0000-4000-8000-000000004101", 2),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");

    // The buyer's client recovers: the preparation replays its reference,
    // and the registration it lost lands after the window.
    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::prepare_locks_command(&order.payment_id, 103),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "replay: {body}");
    assert_eq!(body["result"]["client_reference"], json!(reference));
    let (status, body) = execute(
        &app,
        &buyer.token,
        &register_locks_command(
            &order.payment_id,
            2,
            TEST_BUNDLE_ID,
            &lock_resource_for(&seller.pubky),
            104,
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "registration after the window: {body}"
    );

    fake.complete_matching(&app.pool, TEST_BUNDLE_ID, &order.payment_id)
        .await;
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.locks_completions_applied, 1);
    assert_eq!(summary.payment_windows_expired, 0);
    let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(state, "confirmed");
    assert_eq!(order_state(&app.pool, &order.order_id).await, "paid");
    assert_eq!(listing_quantities(&app.pool).await, (0, 0, 1));
}

// A preparation that is never registered holds the unit only for the
// registration grace, not the live-task bound: a prepared row has no bundle
// id to look up, so a longer hold would let a buyer pin the unit by
// preparing and walking away. One second before the grace ends the sweep
// keeps the order; at its end it expires the payment, cancels the order and
// restocks.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_prepared_payment_is_held_only_for_the_registration_grace(pool: PgPool) {
    let (app, _fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::prepare_locks_command(&order.payment_id, 105),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "preparation: {body}");

    app.clock
        .advance_seconds(3_600 + REGISTRATION_GRACE_SECONDS - 1);
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.payment_windows_expired, 0);
    assert_eq!(listing_quantities(&app.pool).await, (0, 1, 0));

    app.clock.advance_seconds(1);
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.payment_windows_expired, 1);
    let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(state, "expired");
    assert_eq!(order_state(&app.pool, &order.order_id).await, "cancelled");
    assert_eq!(listing_quantities(&app.pool).await, (1, 0, 0));
}

// The minted client reference is plaintext only in the authenticated
// response: the durable command_results row stores it sealed to the payment
// and buyer, and an exact replay unseals it back to the same buyer.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn the_prepare_result_is_sealed_at_rest_and_unsealed_on_replay(pool: PgPool) {
    let (app, _fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;

    let command = common::prepare_locks_command(&order.payment_id, 100);
    let (status, body) = execute(&app, &buyer.token, &command).await;
    assert_eq!(status, StatusCode::OK, "preparation: {body}");
    let client_reference = body["result"]["client_reference"]
        .as_str()
        .expect("the response carries the minted reference")
        .to_string();

    let (stored,): (Value,) =
        sqlx::query_as("SELECT result FROM command_results WHERE command_id = $1::uuid")
            .bind(command["command_id"].as_str().expect("command id"))
            .fetch_one(&app.pool)
            .await
            .expect("stored result row exists");
    let serialized = stored.to_string();
    assert!(
        !serialized.contains(&client_reference),
        "the stored result must not contain the plaintext reference"
    );
    assert!(
        stored["result"]["client_reference_sealed"].is_string(),
        "the stored result carries the sealed reference"
    );
    assert!(stored["result"]["client_reference"].is_null());

    // An exact replay returns the same reference, unsealed for the buyer.
    let (status, replay) = execute(&app, &buyer.token, &command).await;
    assert_eq!(status, StatusCode::OK, "{replay}");
    assert_eq!(replay, body, "replay restores the exact original result");

    // Another actor cannot replay the buyer's sealed result: the same
    // command id under a different actor is a NEW command, refused before
    // any correlation detail is exposed.
    let outsider = new_actor(&app).await;
    let (status, replay) = execute(&app, &outsider.token, &command).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{replay}");
    assert_eq!(replay["error"]["code"], json!("UNAUTHORIZED"));
    assert!(!replay.to_string().contains(&client_reference));
}

// The adapter is pinned atomically with the preparation (DESIGN §3.2):
// immediately after prepare — before any bundle attaches — the payment
// adapter is `locks`, the revision has advanced, and the sandbox command
// can no longer drive the payment.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_pins_the_locks_adapter_atomically(pool: PgPool) {
    let (app, _fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;

    let command = common::prepare_locks_command(&order.payment_id, 110);
    let (status, body) = execute(&app, &buyer.token, &command).await;
    assert_eq!(status, StatusCode::OK, "preparation: {body}");
    assert_eq!(body["revision"], json!(2));
    let (state, adapter, revision) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(
        (state.as_str(), adapter.as_str(), revision),
        ("awaiting_entitlement", "locks", 2),
        "the prepared row, the hold, and the adapter switch commit together"
    );
    let (preparation_state,): (String,) =
        sqlx::query_as("SELECT preparation_state FROM payment_locks_correlations")
            .fetch_one(&app.pool)
            .await
            .expect("correlation row exists");
    assert_eq!(preparation_state, "prepared");

    // The sandbox path is already closed, ahead of attachment.
    let (status, body) = execute(
        &app,
        &buyer.token,
        &payment_command(&order.payment_id, 2, "confirmed", 1, 111),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
    let (state, adapter, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(
        (state.as_str(), adapter.as_str()),
        ("awaiting_entitlement", "locks")
    );
}

// The Locks lock point freezes the seller's delivery periods like every
// other payment lock point.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_captures_the_sellers_delivery_periods(pool: PgPool) {
    let (app, _fake) = test_app_with_locks(pool).await;
    let homeserver = common::spawn_fake_homeserver().await;
    let app = common::with_shop_homeserver(app, &homeserver);
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    homeserver.put_shop_record(
        &seller.pubky,
        json!({
            "schemaVersion": 1,
            "recordType": "shop",
            "ownerPubky": seller.pubky,
            "name": "Locks Shop",
            "deliveryAssumeDays": 6,
            "autoCompleteDays": 8,
        }),
    );
    let order = create_pending_locks_order(&app, &seller, &buyer).await;

    let command = common::prepare_locks_command(&order.payment_id, 120);
    let (status, body) = execute(&app, &buyer.token, &command).await;
    assert_eq!(status, StatusCode::OK, "preparation: {body}");
    let terms: (Option<i32>, Option<i32>) = sqlx::query_as(
        "SELECT delivery_assume_days, auto_complete_days FROM orders WHERE id = $1::uuid",
    )
    .bind(&order.order_id)
    .fetch_one(&app.pool)
    .await
    .expect("order row");
    assert_eq!(terms, (Some(6), Some(8)));
}

// An unreadable shop record does not block the preparation: the order freezes
// the configured defaults (NULL periods) and the fallback is alerted.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_proceeds_with_defaults_when_the_shop_record_is_unreadable(pool: PgPool) {
    common::install_log_capture();
    let (app, _fake) = test_app_with_locks(pool).await;
    let homeserver = common::spawn_fake_homeserver().await;
    let app = common::with_shop_homeserver(app, &homeserver);
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;

    homeserver.fail_shop_record(&seller.pubky);
    let command = common::prepare_locks_command(&order.payment_id, 120);
    let (status, body) = execute(&app, &buyer.token, &command).await;
    assert_eq!(status, StatusCode::OK, "preparation: {body}");
    let terms: (Option<i32>, Option<i32>, bool) = sqlx::query_as(
        "SELECT delivery_assume_days, auto_complete_days, \
                delivery_terms_captured_at IS NOT NULL \
         FROM orders WHERE id = $1::uuid",
    )
    .bind(&order.order_id)
    .fetch_one(&app.pool)
    .await
    .expect("order row");
    assert_eq!(terms, (None, None, true));
    assert!(
        common::captured_logs()
            .lines()
            .any(|line| line.contains(&order.order_id)
                && line.contains("ALERT seller_terms_fallback_unreadable_shop_record")
                && line.contains(&seller.pubky)),
        "the fallback is alerted with the seller and the order"
    );
}

// Every designed binding outcome is recorded in the static vocabulary:
// `prepared`/`registered` stamp the correlation row transactionally and
// append to the audit table in the transaction that performs the state
// change. Refusals record NOTHING (the round-cap cut): a refusing command
// rolls back whole, so the audit holds exactly the two success outcomes.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn every_designed_binding_outcome_is_recorded(pool: PgPool) {
    let (app, _fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    // Two units: one order binds fully, one stays unprepared.
    let mut listing = register_command(&seller.pubky, 2);
    listing["payload"]["digital_lock"] = json!({
        "policyUri": lock_resource_for(&seller.pubky),
        "criterionId": "paykit",
    });
    as_digital_locks_listing(&mut listing);
    let (status, body) = execute(&app, &seller.token, &listing).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = execute(
        &app,
        &buyer.token,
        &as_digital_checkout(checkout_command_with_id(
            &seller.pubky,
            "00000000-0000-4000-8000-000000004002",
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let order = common::PendingOrder {
        order_id: body["result"]["orders"][0]["id"]
            .as_str()
            .expect("order id")
            .to_string(),
        payment_id: body["result"]["payments"][0]["id"]
            .as_str()
            .expect("payment id")
            .to_string(),
    };
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    let (column,): (String,) =
        sqlx::query_as("SELECT binding_outcome FROM payment_locks_correlations")
            .fetch_one(&app.pool)
            .await
            .expect("correlation row exists");
    assert_eq!(column, "registered");

    // A refused second registration appends nothing: the audit holds
    // exactly the two success outcomes, each written by the transaction
    // that performed the state change.
    let (status, body) = execute(
        &app,
        &buyer.token,
        &register_locks_command(
            &order.payment_id,
            3,
            OTHER_BUNDLE_ID,
            &lock_resource_for(&seller.pubky),
            126,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
    assert_eq!(
        body["error"]["message"],
        json!("The payment already has a registered Locks bundle.")
    );
    assert_eq!(
        binding_outcomes(&app.pool, &order.payment_id).await,
        vec!["prepared".to_string(), "registered".to_string()]
    );

    // A refused registration without any preparation writes no row at
    // all — the audit never records refusals.
    let (status, body) = execute(
        &app,
        &buyer.token,
        &checkout_at_listing_revision(&seller.pubky, "00000000-0000-4000-8000-000000004000", 2),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let no_prepare_payment = body["result"]["payments"][0]["id"]
        .as_str()
        .expect("payment id")
        .to_string();
    let (status, body) = execute(
        &app,
        &buyer.token,
        &register_locks_command(
            &no_prepare_payment,
            1,
            TEST_BUNDLE_ID,
            &lock_resource_for(&seller.pubky),
            127,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
    assert!(
        binding_outcomes(&app.pool, &no_prepare_payment)
            .await
            .is_empty(),
        "a refusing command rolls back whole: no audit row"
    );
}

// Prepare state-machine proofs (Sol Wave 1A review, P3-1): same-reference
// replay by the same buyer; a different actor refused before any
// correlation detail; a concurrent double prepare producing exactly one row
// with both callers observing the same reference; and an elapsed
// preparation never replayed. The worker-pass-between-prepare-and-register
// interleaving is pinned by `a_prepared_row_survives_a_worker_pass_untouched`,
// and prepare-after-registration by `prepare_after_registration_is_a_stable_invalid_state`.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_replay_returns_the_same_reference_only_to_the_buyer(pool: PgPool) {
    let (app, _fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let outsider = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;

    let first = common::prepare_locks_command(&order.payment_id, 130);
    let (status, first_body) = execute(&app, &buyer.token, &first).await;
    assert_eq!(status, StatusCode::OK, "preparation: {first_body}");

    // A fresh command id from the same buyer recovers the SAME reference
    // and window — no new hold, no new row, no revision change.
    let second = common::prepare_locks_command(&order.payment_id, 131);
    let (status, second_body) = execute(&app, &buyer.token, &second).await;
    assert_eq!(status, StatusCode::OK, "replay: {second_body}");
    assert_eq!(
        second_body["result"]["client_reference"], first_body["result"]["client_reference"],
        "the same buyer recovers the same server-minted reference"
    );
    assert_eq!(
        second_body["result"]["window_expires_at"],
        first_body["result"]["window_expires_at"]
    );
    assert_eq!(
        count(&app.pool, "SELECT COUNT(*) FROM payment_locks_correlations").await,
        1
    );
    let (_, _, revision) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(revision, 2, "a replay mints nothing and bumps nothing");

    // Neither the seller nor an outsider can prepare (or recover the
    // reference): refused before any correlation detail is exposed.
    for actor in [&seller, &outsider] {
        let command = common::prepare_locks_command(&order.payment_id, 132);
        let (status, body) = execute(&app, &actor.token, &command).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert_eq!(body["error"]["code"], json!("UNAUTHORIZED"));
        assert!(!body.to_string().contains(
            first_body["result"]["client_reference"]
                .as_str()
                .expect("reference")
        ));
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn concurrent_double_prepare_mints_exactly_one_reference(pool: PgPool) {
    let (app, _fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;

    // Two distinct command ids race the same payment: the payment row lock
    // serializes them, the winner mints, and the loser observes the
    // winner's prepared row and recovers the same reference.
    let first = common::prepare_locks_command(&order.payment_id, 140);
    let second = common::prepare_locks_command(&order.payment_id, 141);
    let (first_result, second_result) = tokio::join!(
        send(
            app.router.clone(),
            "POST",
            "/v1/commands",
            Some(&buyer.token),
            &first
        ),
        send(
            app.router.clone(),
            "POST",
            "/v1/commands",
            Some(&buyer.token),
            &second
        ),
    );
    let (first_status, first_body) = first_result;
    let (second_status, second_body) = second_result;
    assert_eq!(first_status, StatusCode::OK, "first: {first_body}");
    assert_eq!(second_status, StatusCode::OK, "second: {second_body}");
    assert_eq!(
        first_body["result"]["client_reference"], second_body["result"]["client_reference"],
        "both callers observe the same server-minted reference"
    );
    assert_eq!(
        count(&app.pool, "SELECT COUNT(*) FROM payment_locks_correlations").await,
        1,
        "exactly one prepared row wins"
    );
    let (state, adapter, revision) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(
        (state.as_str(), adapter.as_str(), revision),
        ("awaiting_entitlement", "locks", 2),
        "one hold, one adapter switch, one revision bump"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_elapsed_preparation_is_never_replayed(pool: PgPool) {
    let (app, _fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::prepare_locks_command(&order.payment_id, 150),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "preparation: {body}");
    let reference = body["result"]["client_reference"]
        .as_str()
        .expect("reference")
        .to_string();

    // The prepared hold lapses with no sweep: a replay must NOT hand back
    // the elapsed reference.
    app.clock
        .advance_seconds(3_600 + REGISTRATION_GRACE_SECONDS);
    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::prepare_locks_command(&order.payment_id, 151),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
    assert_eq!(
        body["error"]["message"],
        json!("The Locks preparation has expired.")
    );
    assert!(!body.to_string().contains(&reference));
    assert_eq!(
        binding_outcomes(&app.pool, &order.payment_id).await,
        vec!["prepared".to_string()],
        "the refusal rolls back whole: only the prepared outcome remains"
    );

    // The sweep terminalises the elapsed preparation.
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.payment_windows_expired, 1);
    let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(state, "expired");
}

// Prepare after registration is a stable INVALID_STATE — it must never
// fall through to a second insert and surface a uniqueness conflict
// (Sol Wave 1A review, P3-2).
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_after_registration_is_a_stable_invalid_state(pool: PgPool) {
    let (app, _fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;

    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::prepare_locks_command(&order.payment_id, 160),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
    assert_eq!(
        body["error"]["message"],
        json!("The payment already has a Locks preparation.")
    );
    // Idempotent under repetition: the same refusal again, never an
    // INVARIANT_VIOLATION uniqueness fall-through.
    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::prepare_locks_command(&order.payment_id, 161),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
    assert_eq!(
        count(&app.pool, "SELECT COUNT(*) FROM payment_locks_correlations").await,
        1
    );
}

// Registration stores only an encrypted correlation bound to the order's
// participants, amount, asset, policy version, and lock resource hash; the
// payment flips to the 'locks' adapter and the bundle id appears nowhere in
// plaintext.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn registration_stores_an_encrypted_bound_correlation(pool: PgPool) {
    let (app, _fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;

    let body = register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    assert_eq!(body["revision"], json!(3));
    assert_eq!(body["result"]["payment"]["adapter"], json!("locks"));
    assert_eq!(
        body["result"]["payment"]["state"],
        json!("awaiting_entitlement"),
        "registration must not advance the payment"
    );
    assert_eq!(body["result"]["verification"]["state"], json!("pending"));
    assert!(body["result"]["verification"]["window_expires_at"].is_string());

    let (payment_id, buyer_pubky, creator_pubky, amount, asset, policy, ciphertext, token): (
        Uuid,
        String,
        String,
        i64,
        String,
        i32,
        Vec<u8>,
        Vec<u8>,
    ) = sqlx::query_as(
        "SELECT payment_id, buyer_pubky, creator_pubky, amount_minor, asset, policy_version, \
         bundle_id_ciphertext, bundle_lookup_token FROM payment_locks_correlations",
    )
    .fetch_one(&app.pool)
    .await
    .expect("correlation row exists");
    assert_eq!(payment_id.to_string(), order.payment_id);
    assert_eq!(buyer_pubky, buyer.pubky);
    assert_eq!(creator_pubky, seller.pubky);
    assert_eq!(amount, 13_700); // 12_500 + 1_200 seller-signed shipping
    assert_eq!(asset, "USD");
    assert_eq!(policy, 1);
    assert!(
        !ciphertext
            .windows(TEST_BUNDLE_ID.len())
            .any(|window| window == TEST_BUNDLE_ID.as_bytes()),
        "the stored ciphertext must not contain the plaintext bundle id"
    );
    assert_ne!(token, TEST_BUNDLE_ID.as_bytes().to_vec());
    assert_eq!(
        count(
            &app.pool,
            "SELECT COUNT(*) FROM events WHERE kind = 'payment.locks_registered'"
        )
        .await,
        1
    );
}

// The registration guards: only the buyer, only the right aggregate and
// revision, only a payment awaiting entitlement, and only a lock resource
// created by the order's seller.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn registration_enforces_participant_state_and_creator_guards(pool: PgPool) {
    let (app, _fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let outsider = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    let resource = lock_resource_for(&seller.pubky);

    let command = register_locks_command(&order.payment_id, 1, TEST_BUNDLE_ID, &resource, 10);
    let (status, body) = execute(&app, &outsider.token, &command).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");

    let (status, body) = execute(&app, &seller.token, &command).await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "only the buyer registers: {body}"
    );

    let missing = register_locks_command(
        &Uuid::new_v4().to_string(),
        1,
        TEST_BUNDLE_ID,
        &resource,
        11,
    );
    let (status, _) = execute(&app, &buyer.token, &missing).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let stale = register_locks_command(&order.payment_id, 7, TEST_BUNDLE_ID, &resource, 12);
    let (status, body) = execute(&app, &buyer.token, &stale).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"]["code"], json!("REVISION_CONFLICT"));
    assert_eq!(body["error"]["current_revision"], json!(1));

    // A lock resource created by someone other than the order's seller is
    // refused: the correlation must bind the lifecycle to the seller.
    let foreign = register_locks_command(
        &order.payment_id,
        1,
        TEST_BUNDLE_ID,
        &lock_resource_for(&outsider.pubky),
        13,
    );
    let (status, body) = execute(&app, &buyer.token, &foreign).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));

    // A payment no longer awaiting entitlement refuses registration.
    let (status, _) = execute(
        &app,
        &buyer.token,
        &payment_command(&order.payment_id, 1, "confirmed", 1, 14),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let confirmed = register_locks_command(&order.payment_id, 2, TEST_BUNDLE_ID, &resource, 15);
    let (status, body) = execute(&app, &buyer.token, &confirmed).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
}

// Replay discipline: exact replay returns the stored result; a changed
// payload under the same command id conflicts; a second registration for
// the same payment is refused; the same lifecycle identity can never
// correlate a second order (unique HMAC lookup token).
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn registration_rejects_changed_replays_and_identity_reuse(pool: PgPool) {
    let (app, _fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let resource = lock_resource_for(&seller.pubky);

    // Two units so the same buyer/seller pair can hold two orders.
    let mut listing = register_command(&seller.pubky, 2);
    listing["payload"]["digital_lock"] = json!({
        "policyUri": lock_resource_for(&seller.pubky),
        "criterionId": "paykit",
    });
    as_digital_locks_listing(&mut listing);
    let (status, _) = execute(&app, &seller.token, &listing).await;
    assert_eq!(status, StatusCode::OK);
    let (status, first_checkout) = execute(
        &app,
        &buyer.token,
        &as_digital_checkout(checkout_command_with_id(
            &seller.pubky,
            "00000000-0000-4000-8000-000000001000",
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    // Ordinary checkout does not hold or bump listing revision, so the
    // second checkout still carries expected_revision 1.
    let mut second = as_digital_checkout(checkout_command_with_id(
        &seller.pubky,
        "00000000-0000-4000-8000-000000001001",
    ));
    second["payload"]["lines"][0]["expected_revision"] = json!(1);
    let (status, second_checkout) = execute(&app, &buyer.token, &second).await;
    assert_eq!(status, StatusCode::OK, "{second_checkout}");
    let first_payment = first_checkout["result"]["payments"][0]["id"]
        .as_str()
        .expect("payment id");
    let second_payment = second_checkout["result"]["payments"][0]["id"]
        .as_str()
        .expect("payment id");

    for (payment_id, command_id) in [(first_payment, 18), (second_payment, 19)] {
        let prepare = json!({
            "version": 1,
            "command_id": common::indexed_command_id(0x8002, command_id),
            "aggregate_id": format!("payment:{payment_id}"),
            "expected_revision": 1,
            "issued_at": "2026-08-19T22:00:00.000Z",
            "kind": "payment.prepare_locks",
            "payload": { "payment_id": payment_id },
        });
        let (status, body) = execute(&app, &buyer.token, &prepare).await;
        assert_eq!(status, StatusCode::OK, "preparation failed: {body}");
    }
    let command = register_locks_command(first_payment, 2, TEST_BUNDLE_ID, &resource, 20);
    let (status, original) = execute(&app, &buyer.token, &command).await;
    assert_eq!(status, StatusCode::OK, "{original}");

    // Exact replay: the stored result, no re-execution.
    let (status, replay) = execute(&app, &buyer.token, &command).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(replay, original);
    assert_eq!(
        count(&app.pool, "SELECT COUNT(*) FROM payment_locks_correlations").await,
        2
    );

    // Changed replay under the same command id: idempotency conflict.
    let mut changed = command.clone();
    changed["payload"]["bundle_id"] = json!(OTHER_BUNDLE_ID);
    let (status, body) = execute(&app, &buyer.token, &changed).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"]["code"], json!("IDEMPOTENCY_CONFLICT"));

    // A different registration for the already-correlated payment: refused.
    let second_registration =
        register_locks_command(first_payment, 3, OTHER_BUNDLE_ID, &resource, 21);
    let (status, body) = execute(&app, &buyer.token, &second_registration).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));

    // The same {creator, bundle_id} identity on another order: rejected by
    // the unique lookup token, not application logic.
    let reused_identity = register_locks_command(second_payment, 2, TEST_BUNDLE_ID, &resource, 22);
    let (status, body) = execute(&app, &buyer.token, &reused_identity).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"]["code"], json!("INVARIANT_VIOLATION"));
}

// Once a payment is correlated to a real Locks lifecycle, the sandbox
// command — a client claim — can no longer advance it.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn sandbox_advance_is_refused_for_a_locks_correlated_payment(pool: PgPool) {
    let (app, _fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;

    for target in ["detected", "confirmed", "expired", "manual_review"] {
        let (status, body) = execute(
            &app,
            &buyer.token,
            &payment_command(&order.payment_id, 3, target, 1, 30),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{target}: {body}");
        assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
    }
    let (state, adapter, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(
        (state.as_str(), adapter.as_str()),
        ("awaiting_entitlement", "locks")
    );
}

// Without the Locks runtime (sandbox-only deployment) the registration
// command is refused outright: fail closed, no correlation is stored.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn registration_is_refused_when_locks_is_not_configured(pool: PgPool) {
    let app = test_app(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;

    let (status, body) = execute(
        &app,
        &buyer.token,
        &register_locks_command(
            &order.payment_id,
            1,
            TEST_BUNDLE_ID,
            &lock_resource_for(&seller.pubky),
            40,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_COMMAND"));
    assert_eq!(
        count(&app.pool, "SELECT COUNT(*) FROM payment_locks_correlations").await,
        0
    );
}

// The worker independently verifies a completed lifecycle and applies the
// full confirmation exactly once: payment confirmed, order paid, receipt
// issued, inventory converted, seller notified. Repeats and simulated
// redeliveries are harmless — the unique payment-confirmed event index and
// the payment-state compare-and-swap decide, not application logic.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn worker_confirms_a_verified_completion_exactly_once(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    fake.complete_matching(&app.pool, TEST_BUNDLE_ID, &order.payment_id)
        .await;

    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.locks_completions_applied, 1);
    assert_eq!(
        fake.lookups(),
        vec![(seller.pubky.clone(), TEST_BUNDLE_ID.to_string())],
        "the service queried the lifecycle for exactly the registered identity"
    );

    let (state, adapter, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!((state.as_str(), adapter.as_str()), ("confirmed", "locks"));
    assert_eq!(order_state(&app.pool, &order.order_id).await, "paid");
    assert_eq!(count(&app.pool, "SELECT COUNT(*) FROM receipts").await, 1);
    assert_eq!(
        count(
            &app.pool,
            "SELECT COUNT(*) FROM events WHERE kind = 'payment.confirmed'"
        )
        .await,
        1
    );
    assert_eq!(
        count(
            &app.pool,
            "SELECT COUNT(*) FROM outbox WHERE kind = 'notification.payment_confirmed'"
        )
        .await,
        1
    );
    let (sold, reserved): (i64, i64) =
        sqlx::query_as("SELECT sold_quantity, reserved_quantity FROM listings")
            .fetch_one(&app.pool)
            .await
            .expect("listing row exists");
    assert_eq!((sold, reserved), (1, 0), "the held unit converted to sold");
    let (verification_state, completed_at): (String, Option<chrono::DateTime<chrono::Utc>>) =
        sqlx::query_as("SELECT verification_state, completed_at FROM payment_locks_correlations")
            .fetch_one(&app.pool)
            .await
            .expect("correlation row exists");
    assert_eq!(verification_state, "completed");
    assert!(completed_at.is_some());

    // A later pass has nothing to verify: the correlation is terminal.
    app.clock.advance_seconds(60);
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.locks_completions_applied, 0);
    assert_eq!(
        fake.lookup_count(),
        1,
        "terminal correlations are not re-polled"
    );

    // A duplicate/reordered completion delivery (simulated by resetting the
    // correlation claim, as a crash between lookup and effect would leave
    // it) cannot repeat any effect.
    sqlx::query(
        "UPDATE payment_locks_correlations SET verification_state = 'pending', \
         last_checked_at = NULL, completed_at = NULL",
    )
    .execute(&app.pool)
    .await
    .expect("reset runs");
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(
        summary.locks_completions_applied, 0,
        "duplicate completion is harmless"
    );
    assert_eq!(
        count(
            &app.pool,
            "SELECT COUNT(*) FROM events WHERE kind = 'payment.confirmed'"
        )
        .await,
        1,
        "still exactly one payment-confirmed event"
    );
    assert_eq!(count(&app.pool, "SELECT COUNT(*) FROM receipts").await, 1);
    let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(state, "confirmed");
}

// Pending, in-progress, not-found, and unavailable lookups leave the
// payment untouched and the correlation pending; polling is rate-limited by
// the poll interval and history rows are appended only on status change.
// A Locks listing checks out as digital, with no delivery address, and the
// Lock Server's verified completion pays that order like any other.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_digital_locks_order_without_an_address_is_confirmed_by_the_worker(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let mut listing = register_command(&seller.pubky, 1);
    listing["payload"]["digital_lock"] = json!({
        "policyUri": lock_resource_for(&seller.pubky),
        "criterionId": "paykit",
    });
    as_digital_locks_listing(&mut listing);
    let (status, body) = execute(&app, &seller.token, &listing).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let mut checkout = as_digital_checkout(checkout_command_with_id(
        &seller.pubky,
        "00000000-0000-4000-8000-000000000150",
    ));
    checkout["payload"]
        .as_object_mut()
        .expect("payload object")
        .remove("delivery_address");
    checkout["payload"]["lines"][0]["fulfillment"] = json!("digital");
    let (status, body) = execute(&app, &buyer.token, &checkout).await;
    assert_eq!(status, StatusCode::OK, "digital Locks checkout: {body}");
    let order = PendingOrder {
        order_id: body["result"]["orders"][0]["id"]
            .as_str()
            .expect("order id")
            .to_string(),
        payment_id: body["result"]["payments"][0]["id"]
            .as_str()
            .expect("payment id")
            .to_string(),
    };
    assert_eq!(body["result"]["orders"][0]["fulfillment"], json!("digital"));

    register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    fake.complete_matching(&app.pool, TEST_BUNDLE_ID, &order.payment_id)
        .await;
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.locks_completions_applied, 1);

    let (state, adapter, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!((state.as_str(), adapter.as_str()), ("confirmed", "locks"));
    assert_eq!(order_state(&app.pool, &order.order_id).await, "paid");
    assert_eq!(count(&app.pool, "SELECT COUNT(*) FROM receipts").await, 1);
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn non_terminal_lifecycles_stay_pending_and_poll_boundedly(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;

    // Not yet submitted upstream: not_found, still pending.
    run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    // Within the poll interval the correlation is not re-claimed.
    run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(fake.lookup_count(), 1, "polling respects the poll interval");

    for (advance, outcome, expected_status) in [
        (
            31,
            LocksLookupOutcome::Status(LocksTaskStatus::Pending),
            "pending",
        ),
        (
            31,
            LocksLookupOutcome::Status(LocksTaskStatus::Pending),
            "pending",
        ),
        (
            31,
            LocksLookupOutcome::Status(LocksTaskStatus::InProgress),
            "in_progress",
        ),
        (31, LocksLookupOutcome::Unavailable, "in_progress"),
    ] {
        app.clock.advance_seconds(advance);
        fake.set_outcome(TEST_BUNDLE_ID, outcome);
        let summary = run_once(&app.state, holder, app.clock.now())
            .await
            .expect("worker pass runs");
        assert_eq!(summary.locks_completions_applied, 0);
        let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
        assert_eq!(state, "awaiting_entitlement");
        let (verification_state, last_observed): (String, Option<String>) = sqlx::query_as(
            "SELECT verification_state, last_observed_status FROM payment_locks_correlations",
        )
        .fetch_one(&app.pool)
        .await
        .expect("correlation row exists");
        assert_eq!(verification_state, "pending");
        assert_eq!(last_observed.as_deref(), Some(expected_status));
    }
    // History: not_found, pending, in_progress — one row per change, none
    // for the repeat or the transport failure.
    let history: Vec<(String, String)> = sqlx::query_as(
        "SELECT observed_status, outcome FROM payment_locks_observations ORDER BY id",
    )
    .fetch_all(&app.pool)
    .await
    .expect("observations listed");
    assert_eq!(
        history,
        vec![
            ("not_found".to_string(), "none".to_string()),
            ("pending".to_string(), "none".to_string()),
            ("in_progress".to_string(), "none".to_string()),
        ]
    );
}

// An upstream terminal failure is recorded and stops polling, but is NOT a
// marketplace expiry: the payment stays awaiting entitlement until the
// marketplace's own payment window elapses (ADR-0019 §7).
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn upstream_failure_is_separate_from_marketplace_expiry(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Status(LocksTaskStatus::Failed),
    );

    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.locks_completions_applied, 0);
    assert_eq!(summary.payment_windows_expired, 0);
    let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(
        state, "awaiting_entitlement",
        "an upstream failure must not expire the payment"
    );
    let (verification_state,): (String,) =
        sqlx::query_as("SELECT verification_state FROM payment_locks_correlations")
            .fetch_one(&app.pool)
            .await
            .expect("correlation row exists");
    assert_eq!(verification_state, "upstream_failed");

    // Terminal upstream state stops polling.
    app.clock.advance_seconds(60);
    run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(fake.lookup_count(), 1);

    // The marketplace window is what expires the payment, on its own clock.
    app.clock.advance_seconds(3_600);
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.payment_windows_expired, 1);
    let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(state, "expired");
    assert_eq!(
        count(
            &app.pool,
            "SELECT COUNT(*) FROM events WHERE kind = 'payment.expired'"
        )
        .await,
        1
    );
}

// The marketplace payment window expires a payment whose task the Lock
// Server has not reported; a completion verified after that expiry with
// stock free completes the order. History is retained, never dropped.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn late_completion_after_window_expiry_completes_when_stock_is_free(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");

    // The window (3600 s) elapses before the Lock Server has the task: the
    // hold releases back to the listing, the payment expires, and the ORDER
    // is cancelled with the stored server reason — the buyer simply checks
    // out again.
    app.clock.advance_seconds(3_601);
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.payment_windows_expired, 1);
    let (state, _, revision) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(state, "expired");
    assert_eq!(revision, 4);
    assert_eq!(order_state(&app.pool, &order.order_id).await, "cancelled");
    let (reason, stock_held): (Option<String>, bool) =
        sqlx::query_as("SELECT cancellation_reason, stock_held FROM orders WHERE id = $1::uuid")
            .bind(&order.order_id)
            .fetch_one(&app.pool)
            .await
            .expect("order row exists");
    assert_eq!(reason.as_deref(), Some("payment window elapsed"));
    assert!(!stock_held);
    let (available, reserved): (i64, i64) =
        sqlx::query_as("SELECT available_quantity, reserved_quantity FROM listings")
            .fetch_one(&app.pool)
            .await
            .expect("listing row exists");
    assert_eq!((available, reserved), (1, 0), "the lapsed hold restocked");
    let (verification_state,): (String,) =
        sqlx::query_as("SELECT verification_state FROM payment_locks_correlations")
            .fetch_one(&app.pool)
            .await
            .expect("correlation row exists");
    assert_eq!(
        verification_state, "pending",
        "an expired window keeps polling so a late completion still surfaces"
    );

    // The completion arrives late with stock free: late_completion pays.
    fake.complete_matching(&app.pool, TEST_BUNDLE_ID, &order.payment_id)
        .await;
    app.clock.advance_seconds(31);
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.locks_completions_applied, 1);
    let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(state, "confirmed");
    assert_eq!(
        order_state(&app.pool, &order.order_id).await,
        "paid",
        "late_completion pays when the unit is free"
    );
    assert_eq!(count(&app.pool, "SELECT COUNT(*) FROM receipts").await, 1);
    let history: Vec<(String, String)> = sqlx::query_as(
        "SELECT observed_status, outcome FROM payment_locks_observations ORDER BY id",
    )
    .fetch_all(&app.pool)
    .await
    .expect("observations listed");
    assert_eq!(
        history,
        vec![
            ("not_found".to_string(), "none".to_string()),
            ("window_elapsed".to_string(), "payment_expired".to_string()),
            ("completed".to_string(), "payment_confirmed".to_string()),
        ],
        "the late completion and its reconciliation history are retained"
    );
    // The history is append-only by trigger.
    sqlx::query("UPDATE payment_locks_observations SET outcome = 'forged'")
        .execute(&app.pool)
        .await
        .expect_err("observations are append-only");
}

/// The listing's `(available, reserved, sold)` quantities.
async fn listing_quantities(pool: &PgPool) -> (i64, i64, i64) {
    sqlx::query_as("SELECT available_quantity, reserved_quantity, sold_quantity FROM listings")
        .fetch_one(pool)
        .await
        .expect("listing row exists")
}

// The interleaving the Locks hold must survive: paykit-server dates a Locks
// invoice from its own `payment_window` (24 h by default), not from
// `LOCKS_PAYMENT_WINDOW_SECONDS` (1 h), so a buyer can pay after the
// marketplace window and the Lock Server still grants access. Releasing the
// unit at the window would let another buyer take it, and the first buyer's
// completion would then find it gone: a cancelled `refund_required` order
// whose buyer already holds the content. While the Lock Server reports the
// task live the order keeps its unit, and the completion confirms it.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_live_locks_task_keeps_its_unit_past_the_window_and_confirms(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let rival = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Status(LocksTaskStatus::Pending),
    );
    run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");

    app.clock.advance_seconds(3_601);
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(
        summary.payment_windows_expired, 0,
        "a live Locks task is not swept at the window"
    );
    let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(state, "awaiting_entitlement");
    assert_eq!(
        order_state(&app.pool, &order.order_id).await,
        "pending_payment"
    );
    assert_eq!(listing_quantities(&app.pool).await, (0, 1, 0));

    let (status, body) = execute(
        &app,
        &rival.token,
        &checkout_at_listing_revision(&seller.pubky, "00000000-0000-4000-8000-000000004100", 2),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(
        body["error"]["message"],
        json!(
            "Another buyer's payment is holding this item. If it isn't completed in time, the item restocks."
        )
    );

    // The buyer pays an hour after the marketplace window, inside Paykit's.
    app.clock.advance_seconds(3_600);
    fake.complete_matching(&app.pool, TEST_BUNDLE_ID, &order.payment_id)
        .await;
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.locks_completions_applied, 1);
    let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(state, "confirmed");
    assert_eq!(order_state(&app.pool, &order.order_id).await, "paid");
    assert_eq!(count(&app.pool, "SELECT COUNT(*) FROM receipts").await, 1);
    assert_eq!(listing_quantities(&app.pool).await, (0, 0, 1));
    assert_eq!(
        count(
            &app.pool,
            "SELECT COUNT(*) FROM events WHERE kind IN ('payment.expired', 'order.cancelled')"
        )
        .await,
        0
    );
}

// Once the Lock Server ends the task (the buyer let the Paykit proposal or
// payment deadline pass), nothing can grant access any more and the lapsed
// window releases the unit on the next pass.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_lapsed_window_releases_once_the_locks_task_ends(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Status(LocksTaskStatus::InProgress),
    );
    run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    app.clock.advance_seconds(3_601);
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.payment_windows_expired, 0);

    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Status(LocksTaskStatus::Expired),
    );
    app.clock.advance_seconds(31);
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.payment_windows_expired, 1);
    let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(state, "expired");
    assert_eq!(order_state(&app.pool, &order.order_id).await, "cancelled");
    assert_eq!(listing_quantities(&app.pool).await, (1, 0, 0));
}

// Paykit dates a Locks invoice from its creation, up to 600 s after proof
// submission, and a payment it sees before the deadline still confirms
// later. A task that completes one second past the old fixed 24 h bound is
// inside the default `LOCKS_LIVE_TASK_HOLD_SECONDS`, so the unit is still
// held and the order confirms.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_live_locks_task_completing_past_paykits_default_window_confirms(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Status(LocksTaskStatus::Pending),
    );
    run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");

    app.clock.advance_seconds(3_600 + 86_400 + 1);
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.payment_windows_expired, 0);
    assert_eq!(listing_quantities(&app.pool).await, (0, 1, 0));

    fake.complete_matching(&app.pool, TEST_BUNDLE_ID, &order.payment_id)
        .await;
    app.clock.advance_seconds(31);
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.locks_completions_applied, 1);
    let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(state, "confirmed");
    assert_eq!(order_state(&app.pool, &order.order_id).await, "paid");
    assert_eq!(listing_quantities(&app.pool).await, (0, 0, 1));
    assert_eq!(
        count(
            &app.pool,
            "SELECT COUNT(*) FROM events WHERE kind IN ('payment.expired', 'order.cancelled')"
        )
        .await,
        0
    );
}

// A Lock Server that stops answering after reporting the task live cannot
// pin the unit forever: one second past the configured bound the window
// sweep runs, and a completion verified later takes the late-money fork.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_silent_lock_server_holds_a_live_task_only_up_to_the_bound(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let bound = app.state.config.locks_live_task_hold_seconds;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Status(LocksTaskStatus::Pending),
    );
    run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    fake.set_outcome(TEST_BUNDLE_ID, LocksLookupOutcome::Unavailable);

    app.clock.advance_seconds(3_600 + bound - 1);
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.payment_windows_expired, 0);
    assert_eq!(
        order_state(&app.pool, &order.order_id).await,
        "pending_payment"
    );

    app.clock.advance_seconds(2);
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.payment_windows_expired, 1);
    assert_eq!(order_state(&app.pool, &order.order_id).await, "cancelled");
    assert_eq!(listing_quantities(&app.pool).await, (1, 0, 0));

    fake.complete_matching(&app.pool, TEST_BUNDLE_ID, &order.payment_id)
        .await;
    app.clock.advance_seconds(31);
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.locks_completions_applied, 1);
    assert_eq!(
        order_state(&app.pool, &order.order_id).await,
        "paid",
        "the late-money fork completes it while the unit is free"
    );
}

// A registered task the service has never looked up successfully (every
// lookup unavailable, status NULL) may already carry a Paykit invoice: the
// Shop submits the bundle before it registers it. It keeps its unit past
// the window like a live task, up to the same bound.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_never_observed_locks_task_is_held_up_to_the_bound(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let bound = app.state.config.locks_live_task_hold_seconds;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    fake.set_outcome(TEST_BUNDLE_ID, LocksLookupOutcome::Unavailable);
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    let (status,): (Option<String>,) =
        sqlx::query_as("SELECT last_observed_status FROM payment_locks_correlations")
            .fetch_one(&app.pool)
            .await
            .expect("correlation row exists");
    assert_eq!(status, None, "no lookup has succeeded");

    app.clock.advance_seconds(3_601);
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.payment_windows_expired, 0);
    assert_eq!(listing_quantities(&app.pool).await, (0, 1, 0));

    app.clock.advance_seconds(bound - 1);
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.payment_windows_expired, 1);
    assert_eq!(order_state(&app.pool, &order.order_id).await, "cancelled");
    assert_eq!(listing_quantities(&app.pool).await, (1, 0, 0));
}

// A registered bundle the Lock Server does not know (`not_found`) holds
// nothing. The Lock Server creates a task inside the submission request,
// and the Shop registers only after that request returns, so `not_found`
// means a bundle id that was never submitted (registration performs no
// lookup); holding it would let any buyer pin the unit by registering an
// invented bundle id. The buyer's cancel goes through and ends the payment,
// and the window sweep releases the unit as for an unpaid order.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_bundle_the_lock_server_does_not_know_holds_no_unit(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    fake.set_outcome(TEST_BUNDLE_ID, LocksLookupOutcome::NotFound);
    run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(
        correlation_outcome(&app.pool, &order.payment_id).await,
        ("pending".to_string(), Some("not_found".to_string()))
    );

    let (status, body) = request_cancel(&app, &buyer, &order, 67).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(order_state(&app.pool, &order.order_id).await, "cancelled");
    assert_eq!(listing_quantities(&app.pool).await, (1, 0, 0));
    let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(state, "expired", "the cancel ends the Locks payment");
    assert_eq!(
        observation_history(&app.pool, &order.payment_id).await,
        vec![
            ("not_found".to_string(), "none".to_string()),
            ("buyer_cancelled".to_string(), "payment_expired".to_string()),
        ]
    );
}

// The Lock Server reported the task `completed`, but its binding cannot be
// verified yet and is being retried (`retry_binding_malformed`). The buyer
// already holds access, so, as with money observed on a Paykit request, the
// buyer's cancel is refused and the order keeps its unit. The window sweep
// is unchanged: it still releases this state at the window.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_buyer_cancel_is_refused_while_a_completed_task_is_being_verified(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::CompletedMalformedBinding,
    );
    run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(
        correlation_outcome(&app.pool, &order.payment_id).await,
        (
            "pending".to_string(),
            Some("retry_binding_malformed".to_string())
        )
    );

    let (status, body) = request_cancel(&app, &buyer, &order, 71).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"), "{body}");
    assert_eq!(
        body["error"]["message"],
        json!("This order can no longer be cancelled.")
    );
    assert_eq!(
        order_state(&app.pool, &order.order_id).await,
        "pending_payment"
    );
    assert_eq!(listing_quantities(&app.pool).await, (0, 1, 0));
    let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(state, "awaiting_entitlement");

    app.clock.advance_seconds(3_601);
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.payment_windows_expired, 1);
    assert_eq!(listing_quantities(&app.pool).await, (1, 0, 0));
}

// A lookup in flight while the window lapses, answering after the sweep's
// discovery read the task as not live (`not_found`). The verifier commits
// `pending` before the sweep decides; the sweep must see it and keep the
// unit. A separate transaction parks the sweep after discovery with two locks
// the verifier's status write does not conflict with: a key-share lock on the
// correlation row and an uncommitted event on the payment's next revision. A
// sweep that locks the correlation waits at the first; one that does not
// stops at the second, after it has already decided to expire the order.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_task_seen_live_after_the_sweeps_discovery_keeps_its_unit(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    let locks = app.state.locks.clone().expect("locks runtime");
    fake.set_outcome(TEST_BUNDLE_ID, LocksLookupOutcome::NotFound);
    workers::verify_due_locks_lifecycles(&app.state, &locks, app.clock.now())
        .await
        .expect("first lookup");
    assert_eq!(
        correlation_outcome(&app.pool, &order.payment_id).await,
        ("pending".to_string(), Some("not_found".to_string()))
    );

    app.clock.advance_seconds(3_601);
    let now = app.clock.now();
    let release = fake.park_next_lookup();
    let verifier = tokio::spawn({
        let state = app.state.clone();
        let locks = locks.clone();
        async move { workers::verify_due_locks_lifecycles(&state, &locks, now).await }
    });
    while fake.lookup_count() < 2 {
        tokio::task::yield_now().await;
    }

    let options = app.pool.connect_options().clone();
    let mut holder = PgConnection::connect_with(&options)
        .await
        .expect("holder connection");
    sqlx::query("BEGIN")
        .execute(&mut holder)
        .await
        .expect("holder transaction");
    sqlx::query(
        "SELECT id FROM payment_locks_correlations WHERE payment_id = $1::uuid FOR KEY SHARE",
    )
    .bind(&order.payment_id)
    .execute(&mut holder)
    .await
    .expect("key-share the correlation");
    let (_, _, revision) = payment_state(&app.pool, &order.payment_id).await;
    sqlx::query(
        "INSERT INTO events (id, command_id, aggregate_id, revision, actor_pubky, kind, occurred_at) \
         VALUES ($1, $2, $3, $4, 'lock-order-test', 'test.hold', now())",
    )
    .bind(Uuid::new_v4())
    .bind(Uuid::new_v4())
    .bind(format!("payment:{}", order.payment_id))
    .bind(revision + 1)
    .execute(&mut holder)
    .await
    .expect("park the sweep on the payment's next event");
    let (holder_pid,): (i32,) = sqlx::query_as("SELECT pg_backend_pid()")
        .fetch_one(&mut holder)
        .await
        .expect("holder pid");

    let sweep = tokio::spawn({
        let state = app.state.clone();
        async move { workers::expire_due_payment_windows(&state, now).await }
    });
    let started = tokio::time::Instant::now();
    loop {
        let parked: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
             WHERE datname = current_database() AND pid <> $1 AND wait_event_type = 'Lock')",
        )
        .bind(holder_pid)
        .fetch_one(&app.pool)
        .await
        .expect("lock-wait probe");
        if parked {
            break;
        }
        assert!(
            !sweep.is_finished(),
            "the sweep finished without reaching the parked order"
        );
        assert!(
            started.elapsed() < std::time::Duration::from_secs(10),
            "the sweep never parked after discovery"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }

    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Status(LocksTaskStatus::Pending),
    );
    release.notify_one();
    let applied = verifier
        .await
        .expect("verifier joins")
        .expect("verifier pass");
    assert_eq!(applied, 0);
    assert_eq!(
        correlation_outcome(&app.pool, &order.payment_id).await,
        ("pending".to_string(), Some("pending".to_string())),
        "the verifier committed the live status while the sweep was parked"
    );

    sqlx::query("ROLLBACK")
        .execute(&mut holder)
        .await
        .expect("holder rollback");
    let expired = sweep.await.expect("sweep joins").expect("window sweep");
    assert_eq!(expired, 0, "a task live at the decision is not swept");
    let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(state, "awaiting_entitlement");
    assert_eq!(
        order_state(&app.pool, &order.order_id).await,
        "pending_payment"
    );
    assert_eq!(listing_quantities(&app.pool).await, (0, 1, 0));
}

// A verified completion whose order can no longer be confirmed (here the
// order lost its hold) is retained under manual review instead of
// confirming the order, and instead of vanishing.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn completion_that_cannot_confirm_the_order_goes_to_manual_review(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    sqlx::query("UPDATE orders SET stock_held = false WHERE id = $1::uuid")
        .bind(&order.order_id)
        .execute(&app.pool)
        .await
        .expect("hold flag cleared");

    fake.complete_matching(&app.pool, TEST_BUNDLE_ID, &order.payment_id)
        .await;
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.locks_completions_applied, 1);
    let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(state, "manual_review");
    assert_eq!(
        order_state(&app.pool, &order.order_id).await,
        "pending_payment"
    );
    assert_eq!(count(&app.pool, "SELECT COUNT(*) FROM receipts").await, 0);
    assert_eq!(
        count(
            &app.pool,
            "SELECT COUNT(*) FROM events WHERE kind = 'payment.confirmed'"
        )
        .await,
        0,
        "a dead order is never confirmed"
    );
}

/// The buyer's `order.cancel_request` at the order's current revision.
async fn request_cancel(
    app: &TestApp,
    buyer: &TestActor,
    order: &PendingOrder,
    command_number: u64,
) -> (StatusCode, Value) {
    execute(
        app,
        &buyer.token,
        &cancel_command(app, order, command_number).await,
    )
    .await
}

async fn cancel_command(app: &TestApp, order: &PendingOrder, command_number: u64) -> Value {
    let (revision,): (i64,) = sqlx::query_as("SELECT revision FROM orders WHERE id = $1::uuid")
        .bind(&order.order_id)
        .fetch_one(&app.pool)
        .await
        .expect("order row");
    common::order_command(
        "order.cancel_request",
        &order.order_id,
        revision,
        json!({ "reason": "Changed my mind" }),
        command_number,
    )
}

fn assert_refused_as_live(status: StatusCode, body: &Value) {
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"), "{body}");
    assert_eq!(body["error"]["reason"], json!("locks_task_live"), "{body}");
}

// The service cannot end a Locks task at the Lock Server, so while the
// registered task can still grant the buyer access (never looked up yet, or
// reported pending) the buyer's cancel is refused and the order keeps its
// unit. The completion that follows confirms the held order.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_buyer_cancel_is_refused_while_the_locks_task_is_live_and_the_completion_confirms(
    pool: PgPool,
) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;

    let (status, body) = request_cancel(&app, &buyer, &order, 60).await;
    assert_refused_as_live(status, &body);

    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Status(LocksTaskStatus::Pending),
    );
    run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    let (status, body) = request_cancel(&app, &buyer, &order, 61).await;
    assert_refused_as_live(status, &body);
    assert_eq!(
        order_state(&app.pool, &order.order_id).await,
        "pending_payment"
    );
    assert_eq!(listing_quantities(&app.pool).await, (0, 1, 0));

    fake.complete_matching(&app.pool, TEST_BUNDLE_ID, &order.payment_id)
        .await;
    app.clock.advance_seconds(31);
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.locks_completions_applied, 1);
    let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(state, "confirmed");
    assert_eq!(order_state(&app.pool, &order.order_id).await, "paid");
    assert_eq!(listing_quantities(&app.pool).await, (0, 0, 1));
    assert_eq!(
        count(
            &app.pool,
            "SELECT COUNT(*) FROM events WHERE kind = 'order.cancelled'"
        )
        .await,
        0
    );
}

// Once the Lock Server reports the task terminal, nothing can grant access
// any more and the buyer's cancel releases the unit as for any unpaid order.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_buyer_can_cancel_once_the_locks_task_is_terminal(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Status(LocksTaskStatus::InProgress),
    );
    run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    let (status, body) = request_cancel(&app, &buyer, &order, 62).await;
    assert_refused_as_live(status, &body);

    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Status(LocksTaskStatus::Expired),
    );
    app.clock.advance_seconds(31);
    run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(
        correlation_outcome(&app.pool, &order.payment_id).await,
        ("upstream_expired".to_string(), Some("expired".to_string()))
    );
    let (status, body) = request_cancel(&app, &buyer, &order, 63).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(order_state(&app.pool, &order.order_id).await, "cancelled");
    assert_eq!(listing_quantities(&app.pool).await, (1, 0, 0));
    let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(state, "expired", "the cancel ends the Locks payment");
}

/// The rival buyer's Locks preparation for the unit the first order released,
/// so that unit is held again.
async fn hold_the_released_unit(app: &TestApp, seller: &TestActor, rival: &TestActor) {
    let (revision,): (i64,) = sqlx::query_as("SELECT server_revision FROM listings")
        .fetch_one(&app.pool)
        .await
        .expect("listing row");
    let (status, checkout) = execute(
        app,
        &rival.token,
        &checkout_at_listing_revision(
            &seller.pubky,
            "00000000-0000-4000-8000-000000004102",
            revision,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{checkout}");
    let rival_payment = checkout["result"]["payments"][0]["id"]
        .as_str()
        .expect("payment id")
        .to_string();
    let (status, body) = execute(
        app,
        &rival.token,
        &common::prepare_locks_command(&rival_payment, 106),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "rival preparation: {body}");
    assert_eq!(listing_quantities(&app.pool).await, (0, 1, 0));
}

// A Lock Server that keeps reporting the task live holds the cancel only up
// to the same bound as the window sweep: `LOCKS_LIVE_TASK_HOLD_SECONDS` past
// the window, the buyer's cancel releases the unit and ends the payment
// with the order. The task still completes afterwards and the unit has been
// sold again, so the completion takes the late-money fork: refund-required,
// never a confirmation of the cancelled order and never a review without a
// reason.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_buyer_can_cancel_a_live_locks_task_past_the_bound(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let bound = app.state.config.locks_live_task_hold_seconds;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let rival = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Status(LocksTaskStatus::Pending),
    );
    run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");

    app.clock.advance_seconds(3_600 + bound - 1);
    let (status, body) = request_cancel(&app, &buyer, &order, 64).await;
    assert_refused_as_live(status, &body);

    app.clock.advance_seconds(2);
    let (status, body) = request_cancel(&app, &buyer, &order, 65).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(order_state(&app.pool, &order.order_id).await, "cancelled");
    assert_eq!(listing_quantities(&app.pool).await, (1, 0, 0));
    let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(state, "expired", "the cancel ends the Locks payment");
    assert_eq!(
        observation_history(&app.pool, &order.payment_id).await,
        vec![
            ("pending".to_string(), "none".to_string()),
            ("buyer_cancelled".to_string(), "payment_expired".to_string()),
        ]
    );
    assert_eq!(
        correlation_outcome(&app.pool, &order.payment_id).await,
        ("pending".to_string(), Some("pending".to_string())),
        "the correlation keeps polling"
    );

    hold_the_released_unit(&app, &seller, &rival).await;
    fake.complete_matching(&app.pool, TEST_BUNDLE_ID, &order.payment_id)
        .await;
    let locks = app.state.locks.clone().expect("locks runtime");
    let applied = workers::verify_due_locks_lifecycles(&app.state, &locks, app.clock.now())
        .await
        .expect("verification pass");
    assert_eq!(applied, 1);
    assert_eq!(
        review_facts(&app.pool, &order.payment_id).await,
        (
            "manual_review".to_string(),
            Some("refund_required".to_string())
        )
    );
    assert_eq!(order_state(&app.pool, &order.order_id).await, "cancelled");
    assert_eq!(count(&app.pool, "SELECT COUNT(*) FROM receipts").await, 0);
    assert_eq!(listing_quantities(&app.pool).await, (0, 1, 0));
}

/// The payment's state and review reason.
async fn review_facts(pool: &PgPool, payment_id: &str) -> (String, Option<String>) {
    sqlx::query_as("SELECT state, review_reason FROM payments WHERE id = $1::uuid")
        .bind(payment_id)
        .fetch_one(pool)
        .await
        .expect("payment row exists")
}

// A lookup in flight while the buyer cancels: the Lock Server first did not
// know the task (`not_found`, so a cancel would be allowed), and the parked
// lookup answers `pending`. A separate transaction parks the cancel with two
// locks the verifier's status write does not conflict with: a key-share lock
// on the correlation row and an uncommitted event on the order's next
// revision. A cancel that locks the correlation waits at the first; one that
// does not stops at the second, after it has already decided to release.
// The verifier commits `pending` while the cancel is parked, and the cancel
// must then be refused.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_buyer_cancel_sees_a_live_status_the_verifier_commits_meanwhile(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    let locks = app.state.locks.clone().expect("locks runtime");
    fake.set_outcome(TEST_BUNDLE_ID, LocksLookupOutcome::NotFound);
    workers::verify_due_locks_lifecycles(&app.state, &locks, app.clock.now())
        .await
        .expect("first lookup");

    app.clock.advance_seconds(61);
    let release = fake.park_next_lookup();
    let verifier = tokio::spawn({
        let state = app.state.clone();
        let locks = locks.clone();
        let now = app.clock.now();
        async move { workers::verify_due_locks_lifecycles(&state, &locks, now).await }
    });
    while fake.lookup_count() < 2 {
        tokio::task::yield_now().await;
    }

    let options = app.pool.connect_options().clone();
    let mut holder = PgConnection::connect_with(&options)
        .await
        .expect("holder connection");
    sqlx::query("BEGIN")
        .execute(&mut holder)
        .await
        .expect("holder transaction");
    sqlx::query(
        "SELECT id FROM payment_locks_correlations WHERE payment_id = $1::uuid FOR KEY SHARE",
    )
    .bind(&order.payment_id)
    .execute(&mut holder)
    .await
    .expect("key-share the correlation");
    let (revision,): (i64,) = sqlx::query_as("SELECT revision FROM orders WHERE id = $1::uuid")
        .bind(&order.order_id)
        .fetch_one(&app.pool)
        .await
        .expect("order row");
    sqlx::query(
        "INSERT INTO events (id, command_id, aggregate_id, revision, actor_pubky, kind, occurred_at) \
         VALUES ($1, $2, $3, $4, 'lock-order-test', 'test.hold', now())",
    )
    .bind(Uuid::new_v4())
    .bind(Uuid::new_v4())
    .bind(format!("order:{}", order.order_id))
    .bind(revision + 1)
    .execute(&mut holder)
    .await
    .expect("park the cancel on the order's next event");
    let (holder_pid,): (i32,) = sqlx::query_as("SELECT pg_backend_pid()")
        .fetch_one(&mut holder)
        .await
        .expect("holder pid");

    let cancel = cancel_command(&app, &order, 66).await;
    let interleave = async {
        let started = tokio::time::Instant::now();
        loop {
            let parked: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
                 WHERE datname = current_database() AND pid <> $1 AND wait_event_type = 'Lock')",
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
                "the cancel never parked"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        fake.set_outcome(
            TEST_BUNDLE_ID,
            LocksLookupOutcome::Status(LocksTaskStatus::Pending),
        );
        release.notify_one();
        let applied = verifier
            .await
            .expect("verifier joins")
            .expect("verifier pass");
        assert_eq!(applied, 0);
        assert_eq!(
            correlation_outcome(&app.pool, &order.payment_id).await,
            ("pending".to_string(), Some("pending".to_string())),
            "the verifier committed the live status while the cancel was parked"
        );
        sqlx::query("ROLLBACK")
            .execute(&mut holder)
            .await
            .expect("holder rollback");
    };
    let ((status, body), ()) = tokio::join!(execute(&app, &buyer.token, &cancel), interleave);
    assert_refused_as_live(status, &body);
    assert_eq!(
        order_state(&app.pool, &order.order_id).await,
        "pending_payment"
    );
    assert_eq!(listing_quantities(&app.pool).await, (0, 1, 0));
}

/// A connection holding an open transaction that key-share locks the
/// payment's correlation row, and its backend pid. A transaction that
/// locks the correlation `FOR UPDATE` waits for it; the verifier's status
/// writes do not.
async fn key_share_the_correlation(app: &TestApp, payment_id: &str) -> (PgConnection, i32) {
    hold_row_lock(
        app,
        "SELECT id FROM payment_locks_correlations WHERE payment_id = $1::uuid FOR KEY SHARE",
        payment_id,
    )
    .await
}

/// Waits until `waiters` backends other than `holder_pid` wait on a row lock.
async fn wait_for_lock_waiters(pool: &PgPool, holder_pid: i32, waiters: i64, what: &str) {
    let started = tokio::time::Instant::now();
    loop {
        let waiting: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pg_stat_activity \
             WHERE datname = current_database() AND pid <> $1 AND wait_event_type = 'Lock'",
        )
        .bind(holder_pid)
        .fetch_one(pool)
        .await
        .expect("lock-wait probe");
        if waiting >= waiters {
            return;
        }
        assert!(
            started.elapsed() < std::time::Duration::from_secs(10),
            "{what} never parked"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
}

// The buyer cancels a prepared payment while its registration is in flight.
// The cancel locks the payment and is parked before the correlation; the
// registration then waits for the payment. When the cancel resumes, the
// correlation is still `prepared`: the bundle may already be at the Lock
// Server, so the cancel is refused, and the registration that waited behind
// it attaches the bundle to the held order.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_buyer_cancel_racing_the_registration_of_a_prepared_payment_is_refused(pool: PgPool) {
    let (app, _fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::prepare_locks_command(&order.payment_id, 107),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "preparation: {body}");

    let (mut holder, holder_pid) = key_share_the_correlation(&app, &order.payment_id).await;
    let cancel = cancel_command(&app, &order, 69).await;
    let register = register_locks_command(
        &order.payment_id,
        2,
        TEST_BUNDLE_ID,
        &lock_resource_for(&seller.pubky),
        108,
    );
    let interleave = async {
        wait_for_lock_waiters(&app.pool, holder_pid, 1, "the cancel").await;
        let release = async {
            wait_for_lock_waiters(&app.pool, holder_pid, 2, "the registration").await;
            sqlx::query("ROLLBACK")
                .execute(&mut holder)
                .await
                .expect("holder rollback");
        };
        let (registration, ()) = tokio::join!(execute(&app, &buyer.token, &register), release);
        registration
    };
    let ((status, body), (registration_status, registration_body)) =
        tokio::join!(execute(&app, &buyer.token, &cancel), interleave);
    assert_refused_as_live(status, &body);
    assert_eq!(
        registration_status,
        StatusCode::OK,
        "registration: {registration_body}"
    );
    assert_eq!(
        order_state(&app.pool, &order.order_id).await,
        "pending_payment"
    );
    assert_eq!(listing_quantities(&app.pool).await, (0, 1, 0));
    let (preparation_state,): (String,) = sqlx::query_as(
        "SELECT preparation_state FROM payment_locks_correlations WHERE payment_id = $1::uuid",
    )
    .bind(&order.payment_id)
    .fetch_one(&app.pool)
    .await
    .expect("correlation row exists");
    assert_eq!(preparation_state, "registered");
}

/// A connection holding an open transaction that locks one row with
/// `statement` (bound to `id`), and its backend pid.
async fn hold_row_lock(app: &TestApp, statement: &str, id: &str) -> (PgConnection, i32) {
    let options = app.pool.connect_options().clone();
    let mut holder = PgConnection::connect_with(&options)
        .await
        .expect("holder connection");
    sqlx::query("BEGIN")
        .execute(&mut holder)
        .await
        .expect("holder transaction");
    sqlx::query(statement)
        .bind(id)
        .execute(&mut holder)
        .await
        .expect("holder row lock");
    let (holder_pid,): (i32,) = sqlx::query_as("SELECT pg_backend_pid()")
        .fetch_one(&mut holder)
        .await
        .expect("holder pid");
    (holder, holder_pid)
}

const LOCK_THE_ORDER: &str = "SELECT id FROM orders WHERE id = $1::uuid FOR UPDATE";

/// Prepares the order's Locks payment and returns its window end.
async fn prepare_and_read_window(
    app: &TestApp,
    buyer: &TestActor,
    order: &PendingOrder,
    command_number: u64,
) -> chrono::DateTime<chrono::Utc> {
    let (status, body) = execute(
        app,
        &buyer.token,
        &common::prepare_locks_command(&order.payment_id, command_number),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "preparation: {body}");
    let (window_expires_at,): (chrono::DateTime<chrono::Utc>,) = sqlx::query_as(
        "SELECT window_expires_at FROM payment_locks_correlations WHERE payment_id = $1::uuid",
    )
    .bind(&order.payment_id)
    .fetch_one(&app.pool)
    .await
    .expect("correlation row exists");
    window_expires_at
}

/// Runs `command` while `holder` keeps it waiting on a row lock, moves the
/// clock by `advance_seconds` once it is waiting, then releases the lock.
async fn execute_across_a_lock_wait(
    app: &TestApp,
    token: &str,
    command: &Value,
    mut holder: PgConnection,
    holder_pid: i32,
    advance_seconds: i64,
) -> (StatusCode, Value) {
    let interleave = async {
        wait_for_lock_waiters(&app.pool, holder_pid, 1, "the command").await;
        app.clock.advance_seconds(advance_seconds);
        sqlx::query("ROLLBACK")
            .execute(&mut holder)
            .await
            .expect("holder rollback");
    };
    let (outcome, ()) = tokio::join!(execute(app, token, command), interleave);
    outcome
}

fn assert_preparation_expired(status: StatusCode, body: &Value) {
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"), "{body}");
    assert_eq!(
        body["error"]["message"],
        json!("The Locks preparation has expired."),
        "{body}"
    );
}

// A registration that enters one second before the registration grace ends
// and waits on the order row lock across that bound is judged at the instant
// it holds the lock, so it is refused and the payment stays prepared.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_registration_that_waits_across_the_grace_bound_is_refused(pool: PgPool) {
    let (app, _fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    let window = prepare_and_read_window(&app, &buyer, &order, 120).await;
    app.clock
        .set(window + chrono::Duration::seconds(REGISTRATION_GRACE_SECONDS - 1));

    let (holder, holder_pid) = hold_row_lock(&app, LOCK_THE_ORDER, &order.order_id).await;
    let register = register_locks_command(
        &order.payment_id,
        2,
        TEST_BUNDLE_ID,
        &lock_resource_for(&seller.pubky),
        121,
    );
    let (status, body) =
        execute_across_a_lock_wait(&app, &buyer.token, &register, holder, holder_pid, 2).await;
    assert_preparation_expired(status, &body);
    let (preparation_state,): (String,) = sqlx::query_as(
        "SELECT preparation_state FROM payment_locks_correlations WHERE payment_id = $1::uuid",
    )
    .bind(&order.payment_id)
    .fetch_one(&app.pool)
    .await
    .expect("correlation row exists");
    assert_eq!(preparation_state, "prepared");
    assert_eq!(
        binding_outcomes(&app.pool, &order.payment_id).await,
        ["prepared"]
    );
}

// A registration that waits on the order row lock and acquires it inside
// the grace attaches, and every timestamp it writes is the instant it held
// the lock, not the instant it entered.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_registration_after_a_lock_wait_records_the_instant_it_held_the_locks(pool: PgPool) {
    let (app, _fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    let window = prepare_and_read_window(&app, &buyer, &order, 122).await;
    app.clock.set(window + chrono::Duration::seconds(100));
    let locked_at = window + chrono::Duration::seconds(400);

    let (holder, holder_pid) = hold_row_lock(&app, LOCK_THE_ORDER, &order.order_id).await;
    let register = register_locks_command(
        &order.payment_id,
        2,
        TEST_BUNDLE_ID,
        &lock_resource_for(&seller.pubky),
        123,
    );
    let (status, body) =
        execute_across_a_lock_wait(&app, &buyer.token, &register, holder, holder_pid, 300).await;
    assert_eq!(status, StatusCode::OK, "registration: {body}");

    let (correlation_updated_at,): (chrono::DateTime<chrono::Utc>,) = sqlx::query_as(
        "SELECT updated_at FROM payment_locks_correlations WHERE payment_id = $1::uuid",
    )
    .bind(&order.payment_id)
    .fetch_one(&app.pool)
    .await
    .expect("correlation row exists");
    let (recorded_at,): (chrono::DateTime<chrono::Utc>,) = sqlx::query_as(
        "SELECT recorded_at FROM payment_locks_binding_outcomes \
         WHERE payment_id = $1::uuid AND outcome = 'registered'",
    )
    .bind(&order.payment_id)
    .fetch_one(&app.pool)
    .await
    .expect("registered outcome");
    let (payment_updated_at,): (chrono::DateTime<chrono::Utc>,) =
        sqlx::query_as("SELECT updated_at FROM payments WHERE id = $1::uuid")
            .bind(&order.payment_id)
            .fetch_one(&app.pool)
            .await
            .expect("payment row exists");
    let (occurred_at,): (chrono::DateTime<chrono::Utc>,) = sqlx::query_as(
        "SELECT occurred_at FROM events WHERE aggregate_id = $1 AND kind = 'payment.locks_registered'",
    )
    .bind(format!("payment:{}", order.payment_id))
    .fetch_one(&app.pool)
    .await
    .expect("registration event");
    assert_eq!(
        [
            correlation_updated_at,
            recorded_at,
            payment_updated_at,
            occurred_at
        ],
        [locked_at; 4]
    );
}

// A first preparation that waits on the order row lock arms its hold and
// its window from the instant it held that lock: the window is not
// shortened, nor the preparation backdated, by the time spent waiting.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_first_preparation_after_a_lock_wait_arms_its_window_from_the_instant_it_held_the_locks(
    pool: PgPool,
) {
    let (app, _fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    let locked_at = app.clock.now() + chrono::Duration::seconds(300);
    let window =
        locked_at + chrono::Duration::seconds(app.state.config.locks_payment_window_seconds);

    let (holder, holder_pid) = hold_row_lock(&app, LOCK_THE_ORDER, &order.order_id).await;
    let prepare = common::prepare_locks_command(&order.payment_id, 129);
    let (status, body) =
        execute_across_a_lock_wait(&app, &buyer.token, &prepare, holder, holder_pid, 300).await;
    assert_eq!(status, StatusCode::OK, "preparation: {body}");

    let (created_at, window_expires_at): (
        chrono::DateTime<chrono::Utc>,
        chrono::DateTime<chrono::Utc>,
    ) = sqlx::query_as(
        "SELECT created_at, window_expires_at FROM payment_locks_correlations \
             WHERE payment_id = $1::uuid",
    )
    .bind(&order.payment_id)
    .fetch_one(&app.pool)
    .await
    .expect("correlation row exists");
    let (hold_expires_at,): (Option<chrono::DateTime<chrono::Utc>>,) =
        sqlx::query_as("SELECT hold_expires_at FROM orders WHERE id = $1::uuid")
            .bind(&order.order_id)
            .fetch_one(&app.pool)
            .await
            .expect("order row exists");
    assert_eq!(created_at, locked_at);
    assert_eq!(window_expires_at, window);
    assert_eq!(hold_expires_at, Some(window));
}

// A preparation replay that enters one second before the registration grace
// ends and waits on the correlation row lock across that bound is refused:
// it no longer hands out the client reference.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_preparation_replay_that_waits_across_the_grace_bound_is_refused(pool: PgPool) {
    let (app, _fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    let window = prepare_and_read_window(&app, &buyer, &order, 124).await;
    app.clock
        .set(window + chrono::Duration::seconds(REGISTRATION_GRACE_SECONDS - 1));

    let (holder, holder_pid) = key_share_the_correlation(&app, &order.payment_id).await;
    let replay = common::prepare_locks_command(&order.payment_id, 125);
    let (status, body) =
        execute_across_a_lock_wait(&app, &buyer.token, &replay, holder, holder_pid, 2).await;
    assert_preparation_expired(status, &body);
    assert!(body["result"]["client_reference"].is_null(), "{body}");
}

// A buyer cancel of a prepared payment that enters one second before the
// registration grace ends, when the preparation still counts as a live
// task, and waits on the order row lock across that bound is judged at the
// instant it holds the locks: the grace is over, so the order is cancelled,
// and its writes carry that instant.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_buyer_cancel_that_waits_across_the_grace_bound_is_judged_after_the_wait(pool: PgPool) {
    let (app, _fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    let window = prepare_and_read_window(&app, &buyer, &order, 126).await;
    app.clock
        .set(window + chrono::Duration::seconds(REGISTRATION_GRACE_SECONDS - 1));
    let (status, body) = request_cancel(&app, &buyer, &order, 127).await;
    assert_refused_as_live(status, &body);
    let locked_at = window + chrono::Duration::seconds(REGISTRATION_GRACE_SECONDS + 1);

    let (holder, holder_pid) = hold_row_lock(&app, LOCK_THE_ORDER, &order.order_id).await;
    let cancel = cancel_command(&app, &order, 128).await;
    let (status, body) =
        execute_across_a_lock_wait(&app, &buyer.token, &cancel, holder, holder_pid, 2).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(order_state(&app.pool, &order.order_id).await, "cancelled");
    assert_eq!(listing_quantities(&app.pool).await, (1, 0, 0));
    let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(state, "expired");
    let (payment_updated_at,): (chrono::DateTime<chrono::Utc>,) =
        sqlx::query_as("SELECT updated_at FROM payments WHERE id = $1::uuid")
            .bind(&order.payment_id)
            .fetch_one(&app.pool)
            .await
            .expect("payment row exists");
    let (order_updated_at,): (chrono::DateTime<chrono::Utc>,) =
        sqlx::query_as("SELECT updated_at FROM orders WHERE id = $1::uuid")
            .bind(&order.order_id)
            .fetch_one(&app.pool)
            .await
            .expect("order row exists");
    assert_eq!([payment_updated_at, order_updated_at], [locked_at; 2]);
}

// The window sweep discovers a registered payment the Lock Server answered
// `not_found` for, then waits on its correlation row lock. The expiry is
// stamped with the instant the sweep held that lock, not the instant its
// pass began.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_window_sweep_that_waits_on_the_correlation_stamps_the_instant_it_held_it(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    let locks = app.state.locks.clone().expect("locks runtime");
    fake.set_outcome(TEST_BUNDLE_ID, LocksLookupOutcome::NotFound);
    workers::verify_due_locks_lifecycles(&app.state, &locks, app.clock.now())
        .await
        .expect("lookup");
    app.clock.advance_seconds(3_601);
    let locked_at = app.clock.now() + chrono::Duration::seconds(50);

    let (mut holder, holder_pid) = key_share_the_correlation(&app, &order.payment_id).await;
    let interleave = async {
        wait_for_lock_waiters(&app.pool, holder_pid, 1, "the sweep").await;
        app.clock.advance_seconds(50);
        sqlx::query("ROLLBACK")
            .execute(&mut holder)
            .await
            .expect("holder rollback");
    };
    let (expired, ()) = tokio::join!(
        workers::expire_due_payment_windows(&app.state, app.clock.now()),
        interleave
    );
    assert_eq!(expired.expect("window sweep"), 1);
    assert_eq!(order_state(&app.pool, &order.order_id).await, "cancelled");
    let (payment_updated_at,): (chrono::DateTime<chrono::Utc>,) =
        sqlx::query_as("SELECT updated_at FROM payments WHERE id = $1::uuid")
            .bind(&order.payment_id)
            .fetch_one(&app.pool)
            .await
            .expect("payment row exists");
    let (order_updated_at,): (chrono::DateTime<chrono::Utc>,) =
        sqlx::query_as("SELECT updated_at FROM orders WHERE id = $1::uuid")
            .bind(&order.order_id)
            .fetch_one(&app.pool)
            .await
            .expect("order row exists");
    assert_eq!([payment_updated_at, order_updated_at], [locked_at; 2]);
}

// A completion lands while the buyer cancels past the bound. Its lookup has
// claimed the row and is parked; the cancel locks the payment and is parked
// before the correlation; the released completion then waits for the
// payment. The cancel commits first and ends the payment with the order, so
// the completion reads an expired payment and takes the late-money fork,
// which completes the order while its unit is still free, instead of
// failing to confirm a cancelled order and parking the money in a review
// without a reason.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_completion_racing_a_buyer_cancel_past_the_bound_takes_the_late_money_fork(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder_id = Uuid::new_v4();
    let bound = app.state.config.locks_live_task_hold_seconds;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Status(LocksTaskStatus::Pending),
    );
    run_once(&app.state, holder_id, app.clock.now())
        .await
        .expect("worker pass runs");

    app.clock.advance_seconds(3_600 + bound + 1);
    let now = app.clock.now();
    let locks = app.state.locks.clone().expect("locks runtime");
    fake.complete_matching(&app.pool, TEST_BUNDLE_ID, &order.payment_id)
        .await;
    let release_lookup = fake.park_next_lookup();
    let verifier = tokio::spawn({
        let state = app.state.clone();
        let locks = locks.clone();
        async move { workers::verify_due_locks_lifecycles(&state, &locks, now).await }
    });
    while fake.lookup_count() < 2 {
        tokio::task::yield_now().await;
    }

    let (mut holder, holder_pid) = key_share_the_correlation(&app, &order.payment_id).await;
    let cancel = cancel_command(&app, &order, 70).await;
    let interleave = async {
        wait_for_lock_waiters(&app.pool, holder_pid, 1, "the cancel").await;
        release_lookup.notify_one();
        wait_for_lock_waiters(&app.pool, holder_pid, 2, "the completion").await;
        sqlx::query("ROLLBACK")
            .execute(&mut holder)
            .await
            .expect("holder rollback");
    };
    let ((status, body), ()) = tokio::join!(execute(&app, &buyer.token, &cancel), interleave);
    assert_eq!(status, StatusCode::OK, "{body}");
    let applied = verifier
        .await
        .expect("verifier joins")
        .expect("verifier pass");
    assert_eq!(applied, 1);

    assert_eq!(
        review_facts(&app.pool, &order.payment_id).await,
        ("confirmed".to_string(), None)
    );
    assert_eq!(order_state(&app.pool, &order.order_id).await, "paid");
    assert_eq!(listing_quantities(&app.pool).await, (0, 0, 1));
    assert_eq!(
        observation_history(&app.pool, &order.payment_id).await,
        vec![
            ("pending".to_string(), "none".to_string()),
            ("buyer_cancelled".to_string(), "payment_expired".to_string()),
            ("completed".to_string(), "payment_confirmed".to_string()),
        ]
    );
}

// The verification task participates in the lease discipline like every
// other worker task: an instance that does not hold the lease skips it, and
// the task is recovered after the lease lapses.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn locks_verification_respects_worker_leases(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let instance_a = Uuid::new_v4();
    let instance_b = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    fake.complete_matching(&app.pool, TEST_BUNDLE_ID, &order.payment_id)
        .await;

    let now = app.clock.now();
    assert!(try_acquire_lease(
        &app.pool,
        workers::TASK_LOCKS_VERIFICATION,
        instance_a,
        now,
        30
    )
    .await
    .expect("lease query runs"));

    let summary = run_once(&app.state, instance_b, now)
        .await
        .expect("worker pass runs");
    assert_eq!(
        summary.locks_completions_applied, 0,
        "excluded instance skips the task"
    );
    assert_eq!(fake.lookup_count(), 0);

    app.clock.advance_seconds(31);
    let summary = run_once(&app.state, instance_b, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(
        summary.locks_completions_applied, 1,
        "the lapsed lease is recovered"
    );
    let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(state, "confirmed");
}

// The checkout-snapshot retention (the round-cap cut): snapshot rows of
// TERMINAL payments older than the retention are purged oldest-first,
// bounded at 500 per pass, UNDER the locks-verification lease — a
// 1,200-row backlog drains over exactly three passes while ordinary
// lifecycle work (a verified completion in the same first pass) is never
// delayed. A young terminal snapshot and an aged but non-terminal one
// survive.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn terminal_checkout_snapshots_drain_boundedly_under_the_lease(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    // Two units: order A registers and completes in the first pass;
    // order B stays awaiting entitlement with an AGED snapshot.
    let mut listing = register_command(&seller.pubky, 2);
    listing["payload"]["digital_lock"] = json!({
        "policyUri": lock_resource_for(&seller.pubky),
        "criterionId": "paykit",
    });
    as_digital_locks_listing(&mut listing);
    let (status, body) = execute(&app, &seller.token, &listing).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = execute(
        &app,
        &buyer.token,
        &as_digital_checkout(common::checkout_command(&seller.pubky)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let order = PendingOrder {
        order_id: body["result"]["orders"][0]["id"]
            .as_str()
            .expect("order id")
            .to_string(),
        payment_id: body["result"]["payments"][0]["id"]
            .as_str()
            .expect("payment id")
            .to_string(),
    };
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    fake.complete_matching(&app.pool, TEST_BUNDLE_ID, &order.payment_id)
        .await;
    let (status, body) = execute(
        &app,
        &buyer.token,
        &checkout_at_listing_revision(&seller.pubky, "00000000-0000-4000-8000-000000004010", 2),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let survivor_payment = body["result"]["payments"][0]["id"]
        .as_str()
        .expect("payment id")
        .to_string();
    // Order B's snapshot is aged past the retention, but its payment is
    // NOT terminal — it must survive every pass.
    sqlx::query(
        "UPDATE payment_locks_checkout_snapshots SET created_at = created_at - interval '91 days' \
         WHERE payment_id = $1::uuid",
    )
    .bind(&survivor_payment)
    .execute(&app.pool)
    .await
    .expect("snapshot aged");

    // The 1,200-row backlog: aged snapshots of payments that went
    // terminal long ago (seeded directly; each terminal payment needs
    // its own order row).
    sqlx::query(
        "INSERT INTO orders (id, buyer_pubky, seller_pubky, revision, state, lines, \
         delivery_address, subtotal_minor, shipping_minor, total_minor, currency, exponent, \
         guarantee_policy_version, payment_id, created_at, updated_at) \
         SELECT gen_random_uuid(), 'buyer', 'seller', 1, 'cancelled', '[]', NULL, 100, 0, 100, \
         'SAT', 0, 1, gen_random_uuid(), $1, $1 FROM generate_series(1, 1200)",
    )
    .bind(app.clock.now() - chrono::Duration::days(91))
    .execute(&app.pool)
    .await
    .expect("backlog orders seeded");
    sqlx::query(
        "INSERT INTO payments (id, order_id, buyer_pubky, seller_pubky, revision, adapter, \
         state, confirmations, amount_minor, currency, exponent, created_at, updated_at) \
         SELECT gen_random_uuid(), id, 'buyer', 'seller', 1, 'sandbox', 'expired', 0, 100, \
         'SAT', 0, $1, $1 FROM orders WHERE seller_pubky = 'seller'",
    )
    .bind(app.clock.now() - chrono::Duration::days(91))
    .execute(&app.pool)
    .await
    .expect("backlog payments seeded");
    sqlx::query(
        "INSERT INTO payment_locks_checkout_snapshots (payment_id, order_id, \
         expected_resource_ciphertext, expected_resource_hash, criterion_id, amount_minor, \
         asset, exponent, expected_reader_pubky, expected_recipient_pubky, created_at) \
         SELECT id, order_id, '\\x00', 'hash', 'paykit', 100, 'SAT', 0, 'buyer', 'seller', $1 \
         FROM payments WHERE seller_pubky = 'seller'",
    )
    .bind(app.clock.now() - chrono::Duration::days(91))
    .execute(&app.pool)
    .await
    .expect("backlog snapshots seeded");
    let backlog = "SELECT COUNT(*) FROM payment_locks_checkout_snapshots \
         WHERE expected_recipient_pubky = 'seller'";
    assert_eq!(count(&app.pool, backlog).await, 1_200);

    // Pass 1: lifecycle work is NOT blocked by the backlog — the
    // completion applies — and the purge takes its bounded first 500.
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(
        summary.locks_completions_applied, 1,
        "lifecycle work is not blocked by the backlog"
    );
    assert_eq!(summary.locks_snapshots_purged, 500);
    assert_eq!(count(&app.pool, backlog).await, 700);
    let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(state, "confirmed");

    // Pass 2 takes the next 500; pass 3 the final 200.
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.locks_snapshots_purged, 500);
    assert_eq!(count(&app.pool, backlog).await, 200);
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.locks_snapshots_purged, 200);
    assert_eq!(count(&app.pool, backlog).await, 0, "the backlog is drained");
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.locks_snapshots_purged, 0, "nothing left to purge");

    // The survivors: order A's snapshot is terminal but young; order B's
    // is aged but its payment never went terminal.
    assert_eq!(
        count(
            &app.pool,
            "SELECT COUNT(*) FROM payment_locks_checkout_snapshots"
        )
        .await,
        2,
        "only the young terminal and the non-terminal snapshots remain"
    );
    let (survivors,): (i64,) = sqlx::query_as(
        "SELECT COUNT(*) FROM payment_locks_checkout_snapshots WHERE payment_id = $1::uuid",
    )
    .bind(&survivor_payment)
    .fetch_one(&app.pool)
    .await
    .expect("survivor counted");
    assert_eq!(survivors, 1, "a non-terminal snapshot is never purged");
}

// Redaction (ADR-0019 §8): the bundle id and the expected lock resource
// appear in no command result, read projection, event, outbox intent, or
// notification — across the whole checkout-prepare-register-confirm flow.
// The resource sentinel is the DYNAMICALLY derived seller-authored lock
// resource planted at checkout, not a fixed constant.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn bundle_and_lock_resource_never_leave_the_correlation_store(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    let expected_resource = lock_resource_for(&seller.pubky);
    let registration = register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    fake.complete_matching(&app.pool, TEST_BUNDLE_ID, &order.payment_id)
        .await;
    run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");

    let assert_redacted = |surface: &str, serialized: &str| {
        assert!(
            !serialized.contains(TEST_BUNDLE_ID),
            "{surface} leaks the bundle id"
        );
        assert!(
            !serialized.contains(&expected_resource),
            "{surface} leaks the expected lock resource planted at checkout"
        );
        assert!(
            !serialized.contains(TEST_LOCK_ID),
            "{surface} leaks the lock resource"
        );
        assert!(
            !serialized.contains("/pub/locks.app/"),
            "{surface} leaks a content-lock path"
        );
        assert!(
            !serialized.contains("locks_bundle_id"),
            "{surface} reintroduces the removed bundle field"
        );
    };

    // The registration command result the buyer received.
    assert_redacted("registration result", &registration.to_string());

    // Every stored command result (idempotent replays serve these bytes).
    let stored_results: Vec<(Value,)> = sqlx::query_as("SELECT result FROM command_results")
        .fetch_all(&app.pool)
        .await
        .expect("command results listed");
    for (result,) in &stored_results {
        assert_redacted("stored command result", &result.to_string());
    }

    // Read projections, as each participant sees them.
    for actor in [&buyer, &seller] {
        let (status, payment) = send(
            app.router.clone(),
            "GET",
            &format!("/v1/payments/{}", order.payment_id),
            Some(&actor.token),
            &json!(null),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_redacted("payment projection", &payment.to_string());
        let (status, order_view) = send(
            app.router.clone(),
            "GET",
            &format!("/v1/orders/{}", order.order_id),
            Some(&actor.token),
            &json!(null),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_redacted("order projection", &order_view.to_string());
        let (status, notifications) = send(
            app.router.clone(),
            "GET",
            "/v1/notifications",
            Some(&actor.token),
            &json!(null),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_redacted("notifications projection", &notifications.to_string());
    }

    // Durable side-channel surfaces: the stored order lines, events, outbox
    // intents, notifications, and the observation history hold statuses and
    // ids only.
    for (surface, sql) in [
        (
            "order lines at rest",
            "SELECT COALESCE(string_agg(lines::text, ','), '') FROM orders",
        ),
        (
            "events",
            "SELECT COALESCE(string_agg(kind, ','), '') FROM events",
        ),
        (
            "outbox",
            "SELECT COALESCE(string_agg(payload::text, ','), '') FROM outbox",
        ),
        (
            "notifications",
            "SELECT COALESCE(string_agg(type || aggregate_id, ','), '') FROM notifications",
        ),
        (
            "observations",
            "SELECT COALESCE(string_agg(observed_status || outcome, ','), '') \
             FROM payment_locks_observations",
        ),
    ] {
        let (serialized,): (String,) = sqlx::query_as(sql)
            .fetch_one(&app.pool)
            .await
            .expect("surface query runs");
        assert_redacted(surface, &serialized);
    }

    // At rest, the correlation row holds the bundle id only as ciphertext.
    let (ciphertext, token, hash): (Vec<u8>, Vec<u8>, String) = sqlx::query_as(
        "SELECT bundle_id_ciphertext, bundle_lookup_token, lock_resource_hash \
         FROM payment_locks_correlations",
    )
    .fetch_one(&app.pool)
    .await
    .expect("correlation row exists");
    assert!(!ciphertext
        .windows(TEST_BUNDLE_ID.len())
        .any(|window| window == TEST_BUNDLE_ID.as_bytes()));
    assert_ne!(token, TEST_BUNDLE_ID.as_bytes().to_vec());
    assert_redacted("lock resource hash", &hash);

    // At rest, the immutable checkout-time snapshot — planted dynamically
    // with the SAME seller-authored resource the sentinel scans for — holds
    // that resource only as ciphertext plus its hash.
    let (snapshot_ciphertext, snapshot_hash): (Vec<u8>, String) = sqlx::query_as(
        "SELECT expected_resource_ciphertext, expected_resource_hash \
         FROM payment_locks_checkout_snapshots",
    )
    .fetch_one(&app.pool)
    .await
    .expect("checkout snapshot row exists");
    assert!(
        !snapshot_ciphertext
            .windows(expected_resource.len())
            .any(|window| window == expected_resource.as_bytes()),
        "the checkout snapshot never stores the resource in plaintext"
    );
    assert_redacted("checkout snapshot hash", &snapshot_hash);
}

// Exactly one seller-authored payment lock per order: a cart with zero
// Locks policies is refused at prepare with the static copy, and so is a
// cart whose lines carry two DISTINCT locks (multi-lock aggregation is a
// future design, never an implicit pick).
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_refuses_orders_with_zero_or_multiple_distinct_locks(pool: PgPool) {
    let (app, _fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;

    // Zero locks: a plain listing checkout carries no payment lock.
    let (status, body) = execute(&app, &seller.token, &register_command(&seller.pubky, 1)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = execute(
        &app,
        &buyer.token,
        &checkout_command_with_id(&seller.pubky, "00000000-0000-4000-8000-000000002000"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let payment_id = body["result"]["payments"][0]["id"]
        .as_str()
        .expect("payment id");
    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::prepare_locks_command(payment_id, 60),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
    assert_eq!(
        body["error"]["message"],
        json!("The order has no seller-authored Locks payment lock snapshot.")
    );

    // Multiple distinct locks: two lines from the same seller carrying two
    // different policies collapse to one order, which prepare refuses.
    let mut first = register_listing_command(&seller.pubky, "boots_02", 1, 61);
    first["payload"]["digital_lock"] = json!({
        "policyUri": lock_resource_for_payment(&seller.pubky, 13_700, "USD"),
        "criterionId": "paykit",
    });
    as_digital_locks_listing(&mut first);
    let (status, body) = execute(&app, &seller.token, &first).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let mut second = register_listing_command(&seller.pubky, "boots_03", 1, 63);
    second["payload"]["digital_lock"] = json!({
        "policyUri": lock_resource_for_payment(&seller.pubky, 12_500, "USD"),
        "criterionId": "paykit",
    });
    as_digital_locks_listing(&mut second);
    let (status, body) = execute(&app, &seller.token, &second).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let checkout = as_digital_checkout(json!({
        "version": 1,
        "command_id": "00000000-0000-4000-8000-000000002001",
        "aggregate_id": "checkout:00000000-0000-4000-8000-000000002001",
        "expected_revision": 0,
        "issued_at": "2026-08-19T22:00:00.000Z",
        "kind": "checkout.create",
        "payload": {
            "lines": [
                {
                    "listing_aggregate_id": format!("listing:{}_boots_02", seller.pubky),
                    "expected_revision": 1,
                    "quantity": 1,
                },
                {
                    "listing_aggregate_id": format!("listing:{}_boots_03", seller.pubky),
                    "expected_revision": 1,
                    "quantity": 1,
                },
            ],
            "delivery_address": {
                "name": "Alice Buyer",
                "line1": "1 Market Street",
                "line2": "",
                "city": "New York",
                "region": "NY",
                "postal_code": "10001",
                "country_code": "US",
            },
            "guarantee_policy_version": 1,
        },
    }));
    let (status, body) = execute(&app, &buyer.token, &checkout).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["result"]["orders"].as_array().expect("orders").len(),
        1,
        "same seller and fulfillment split into one order"
    );
    let payment_id = body["result"]["payments"][0]["id"]
        .as_str()
        .expect("payment id");
    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::prepare_locks_command(payment_id, 62),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
    assert_eq!(
        body["error"]["message"],
        json!("The order has no seller-authored Locks payment lock snapshot.")
    );
}

// Identity validation through the handler (not only the pure function): a
// document served at the seller-authoritative path whose bytes no longer
// hash to that path is refused at prepare, and no correlation is created.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_refuses_a_lock_document_with_changed_bytes(pool: PgPool) {
    let seller_key = common::random_keypair();
    let seller_pubky = seller_key.1.clone();
    let mut tampered = lock_document_for(&seller_pubky, 13_700, "USD");
    // One flipped byte: the amount changes, so the canonical bytes no longer
    // derive the advertised lock id (a path mismatch, fail closed).
    tampered["criteria"][0]["params"]["amount"] = json!("13701");
    let resource = lock_resource_for(&seller_pubky);
    let path = resource
        .strip_prefix(&seller_pubky)
        .expect("creator prefixes resource")
        .to_string();
    let app = test_app_with_lock_documents(
        pool,
        HashMap::from([((seller_pubky.clone(), path), tampered)]),
    )
    .await;
    let seller = TestActor {
        token: common::authenticate(&app, &seller_key.0).await,
        keypair: seller_key.0,
        pubky: seller_pubky,
    };
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;

    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::prepare_locks_command(&order.payment_id, 70),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
    assert_eq!(
        body["error"]["message"],
        json!("The seller's Locks document does not match the payment.")
    );
    assert_eq!(
        count(&app.pool, "SELECT COUNT(*) FROM payment_locks_correlations").await,
        0,
        "a path mismatch never creates a correlation"
    );
}

// Locks v0.1 locks carry `payment_in` (whole hours) in the paykit params, and
// paykit-server v0.1.1 requires it on every Locks invoice. Such a lock,
// served at its own content-addressed path, prepares and registers; a
// non-positive `payment_in` is refused at prepare like any other invalid
// paykit param.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_accepts_a_lock_carrying_payment_in(pool: PgPool) {
    for (payment_in, accepted) in [(json!(0), false), (json!(24), true)] {
        let seller_key = common::random_keypair();
        let seller_pubky = seller_key.1.clone();
        let mut document = lock_document_for(&seller_pubky, 13_700, "USD");
        document["criteria"][0]["params"]["payment_in"] = payment_in.clone();
        let typed: marketplace_service::content_lock::ContentLock =
            serde_json::from_value(document.clone()).expect("document decodes");
        let lock_id = typed.lock_id().expect("typed lock id");
        let resource = format!("{seller_pubky}/pub/locks.app/{lock_id}.json");
        let path = format!("/pub/locks.app/{lock_id}.json");
        let app = test_app_with_lock_documents(
            pool.clone(),
            HashMap::from([((seller_pubky.clone(), path), document)]),
        )
        .await;
        let seller = TestActor {
            token: common::authenticate(&app, &seller_key.0).await,
            keypair: seller_key.0,
            pubky: seller_pubky,
        };
        let buyer = new_actor(&app).await;
        let mut listing = register_command(&seller.pubky, 1);
        listing["payload"]["digital_lock"] = json!({
            "policyUri": resource,
            "criterionId": "paykit",
        });
        as_digital_locks_listing(&mut listing);
        let (status, body) = execute(&app, &seller.token, &listing).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "payment_in {payment_in} listing: {body}"
        );
        let (status, body) = execute(
            &app,
            &buyer.token,
            &as_digital_checkout(checkout_command_with_id(
                &seller.pubky,
                "00000000-0000-4000-8000-000000003100",
            )),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::OK,
            "payment_in {payment_in} checkout: {body}"
        );
        let payment_id = body["result"]["payments"][0]["id"]
            .as_str()
            .expect("payment id")
            .to_string();
        let (status, body) = execute(
            &app,
            &buyer.token,
            &common::prepare_locks_command(&payment_id, 74),
        )
        .await;
        if !accepted {
            assert_eq!(
                status,
                StatusCode::CONFLICT,
                "payment_in {payment_in}: {body}"
            );
            assert_eq!(
                body["error"]["message"],
                json!("The seller's Locks document does not match the payment.")
            );
            assert_eq!(
                count(&app.pool, "SELECT COUNT(*) FROM payment_locks_correlations").await,
                0
            );
            continue;
        }
        assert_eq!(status, StatusCode::OK, "payment_in {payment_in}: {body}");
        assert_eq!(
            body["result"]["lock_resource_hash"],
            json!(blake3::hash(resource.as_bytes()).to_hex().to_string())
        );
        let (status, body) = execute(
            &app,
            &buyer.token,
            &register_locks_command(&payment_id, 2, TEST_BUNDLE_ID, &resource, 75),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::OK,
            "payment_in {payment_in} registration: {body}"
        );
        let (preparation_state,): (String,) =
            sqlx::query_as("SELECT preparation_state FROM payment_locks_correlations")
                .fetch_one(&app.pool)
                .await
                .expect("correlation row exists");
        assert_eq!(preparation_state, "registered");
    }
}

// Paykit v1 policy refusals through the handler: a document carrying an
// unknown criterion param (`exponent`) or a lock logic that does not name
// exactly the sole criterion is refused at prepare even though it is served
// at its OWN content-addressed path — upstream rejects both
// (`PaykitPaymentPolicyValidationError::InvalidParams(UnknownField)` /
// `InvalidLockLogic`), and so does the mirror.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_refuses_policy_invalid_documents_at_their_own_path(pool: PgPool) {
    for (case, mutate) in [
        (
            "unknown paykit param",
            Box::new(|document: &mut Value| {
                document["criteria"][0]["params"]["exponent"] = json!("2");
            }) as Box<dyn Fn(&mut Value)>,
        ),
        (
            "criterion not the sole lock-logic member",
            Box::new(|document: &mut Value| {
                document["lock_logic"] = json!({"type": "all", "criteria": ["paykit", "paykit"]});
            }) as Box<dyn Fn(&mut Value)>,
        ),
    ] {
        let seller_key = common::random_keypair();
        let seller_pubky = seller_key.1.clone();
        let mut document = lock_document_for(&seller_pubky, 13_700, "USD");
        mutate(&mut document);
        let typed: marketplace_service::content_lock::ContentLock =
            serde_json::from_value(document.clone()).expect("document decodes");
        let lock_id = typed.lock_id().expect("typed lock id");
        let resource = format!("{seller_pubky}/pub/locks.app/{lock_id}.json");
        let path = format!("/pub/locks.app/{lock_id}.json");
        let app = test_app_with_lock_documents(
            pool.clone(),
            HashMap::from([((seller_pubky.clone(), path), document)]),
        )
        .await;
        let seller = TestActor {
            token: common::authenticate(&app, &seller_key.0).await,
            keypair: seller_key.0,
            pubky: seller_pubky,
        };
        let buyer = new_actor(&app).await;
        let mut listing = register_command(&seller.pubky, 1);
        listing["payload"]["digital_lock"] = json!({
            "policyUri": resource,
            "criterionId": "paykit",
        });
        as_digital_locks_listing(&mut listing);
        let (status, body) = execute(&app, &seller.token, &listing).await;
        assert_eq!(status, StatusCode::OK, "{case} listing: {body}");
        let (status, body) = execute(
            &app,
            &buyer.token,
            &as_digital_checkout(checkout_command_with_id(
                &seller.pubky,
                "00000000-0000-4000-8000-000000003000",
            )),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{case} checkout: {body}");
        let payment_id = body["result"]["payments"][0]["id"]
            .as_str()
            .expect("payment id");
        let (status, body) = execute(
            &app,
            &buyer.token,
            &common::prepare_locks_command(payment_id, 72),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{case}: {body}");
        assert_eq!(body["error"]["code"], json!("INVALID_STATE"), "{case}");
        assert_eq!(
            body["error"]["message"],
            json!("The seller's Locks document does not match the payment."),
            "{case}"
        );
        assert_eq!(
            count(&app.pool, "SELECT COUNT(*) FROM payment_locks_correlations").await,
            0,
            "{case}: a policy-invalid document never creates a correlation"
        );
    }
}

// The immutable checkout-time lock snapshot (Sol Wave 1A review round 2,
// P1-4): a post-checkout mutation of the mutable listing lock columns —
// here an equal-revision `listing.sync` healing lock A to lock B, which is
// expressly permitted — must NOT move an existing order's authority.
// Prepare seals the checkout-time snapshot (A), never the healed row (B).
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_seals_the_checkout_snapshot_not_a_post_checkout_lock_mutation(pool: PgPool) {
    let homeserver = Arc::new(SyncableLocksHomeserver::default());
    let app = test_app_with_homeserver(pool, homeserver.clone()).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let lock_a = lock_resource_for(&seller.pubky);
    let lock_b = lock_resource_for_payment(&seller.pubky, 12_500, "USD");
    assert_ne!(lock_a, lock_b);
    let mut listing = register_command(&seller.pubky, 1);
    listing["payload"]["digital_lock"] = json!({
        "policyUri": lock_a,
        "criterionId": "paykit",
    });
    as_digital_locks_listing(&mut listing);
    homeserver.put_record(
        &seller.pubky,
        "boots_01",
        listing_record_with_lock(1, &lock_a),
    );
    let (status, body) = execute(&app, &seller.token, &listing).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = execute(
        &app,
        &buyer.token,
        &as_digital_checkout(checkout_command_with_id(
            &seller.pubky,
            "00000000-0000-4000-8000-000000005000",
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let payment_id = body["result"]["payments"][0]["id"]
        .as_str()
        .expect("payment id")
        .to_string();

    // The checkout transaction planted the immutable snapshot of lock A.
    let (snapshot_hash,): (String,) = sqlx::query_as(
        "SELECT expected_resource_hash FROM payment_locks_checkout_snapshots \
         WHERE payment_id = $1::uuid",
    )
    .bind(&payment_id)
    .fetch_one(&app.pool)
    .await
    .expect("checkout snapshot row exists");
    assert_eq!(
        snapshot_hash,
        blake3::hash(lock_a.as_bytes()).to_hex().to_string()
    );

    // The interleaving from the review: an equal-revision sync heals the
    // mutable listing rows from lock A to lock B AFTER checkout.
    homeserver.put_record(
        &seller.pubky,
        "boots_01",
        listing_record_with_lock(1, &lock_b),
    );
    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::sync_command(&seller.pubky, "boots_01", 510),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "healing sync: {body}");
    let (current,): (Option<String>,) =
        sqlx::query_as("SELECT digital_lock_policy_uri FROM listings WHERE aggregate_id = $1")
            .bind(format!("listing:{}_boots_01", seller.pubky))
            .fetch_one(&app.pool)
            .await
            .expect("listing row exists");
    assert_eq!(
        current.as_deref(),
        Some(lock_b.as_str()),
        "the mutable listing row really moved to lock B"
    );

    // Prepare seals the checkout snapshot (A), never the healed row (B).
    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::prepare_locks_command(&payment_id, 511),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "prepare: {body}");
    // The buyer is told the terms the payment was prepared against, so a
    // client holding the healed listing (B) can refuse before any task exists.
    assert_eq!(
        body["result"]["lock_resource_hash"],
        json!(blake3::hash(lock_a.as_bytes()).to_hex().to_string()),
        "the prepare result names the checkout-time lock A"
    );
    assert_ne!(
        body["result"]["lock_resource_hash"],
        json!(blake3::hash(lock_b.as_bytes()).to_hex().to_string()),
    );
    assert_eq!(body["result"]["criterion_id"], json!("paykit"));
    assert!(
        !body.to_string().contains(&lock_a),
        "the resource itself is never returned"
    );
    let (status, replay) = execute(
        &app,
        &buyer.token,
        &common::prepare_locks_command(&payment_id, 512),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "prepare replay: {replay}");
    assert_eq!(
        replay["result"]["lock_resource_hash"], body["result"]["lock_resource_hash"],
        "a repeated prepare names the same terms"
    );
    assert_eq!(replay["result"]["criterion_id"], json!("paykit"));
    let (hash, ciphertext): (String, Vec<u8>) = sqlx::query_as(
        "SELECT expected_resource_hash, expected_resource_ciphertext \
         FROM payment_locks_correlations WHERE payment_id = $1::uuid",
    )
    .bind(&payment_id)
    .fetch_one(&app.pool)
    .await
    .expect("correlation row exists");
    assert_eq!(
        hash,
        blake3::hash(lock_a.as_bytes()).to_hex().to_string(),
        "the correlation seals the checkout-time lock A, not the healed B"
    );
    let opened = common::test_locks_keys().open_prepared_value(
        Uuid::parse_str(&payment_id).expect("payment id is a uuid"),
        b"locks-resource:",
        &ciphertext,
    );
    assert_eq!(opened.as_deref(), Some(lock_a.as_str()));
}

// The Shop client (pubky-app fork) validates `digitalLock.policyUri` as
// `pubky://<z32>/pub/locks.app/<LOCKID>.json`, so every Shop-authored
// digital-lock listing record carries that addressed form (production
// 2026-09-17). The service must accept it, persist only the canonical bare
// form, and never treat the respelling of the SAME lock as a change.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn sync_accepts_the_pubky_scheme_policy_uri_and_persists_the_canonical_bare_form(
    pool: PgPool,
) {
    let homeserver = Arc::new(SyncableLocksHomeserver::default());
    let app = test_app_with_homeserver(pool, homeserver.clone()).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let bare = lock_resource_for(&seller.pubky);
    let addressed = format!("pubky://{bare}");

    // A listing record whose policyUri is the Shop's `pubky://` form syncs.
    homeserver.put_record(
        &seller.pubky,
        "boots_01",
        listing_record_with_lock(1, &addressed),
    );
    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::sync_command(&seller.pubky, "boots_01", 600),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "pubky:// sync: {body}");
    assert_eq!(body["revision"], json!(1));
    let (stored,): (Option<String>,) =
        sqlx::query_as("SELECT digital_lock_policy_uri FROM listings WHERE aggregate_id = $1")
            .bind(format!("listing:{}_boots_01", seller.pubky))
            .fetch_one(&app.pool)
            .await
            .expect("listing row exists");
    assert_eq!(
        stored.as_deref(),
        Some(bare.as_str()),
        "the stored policy uri is the canonical bare form"
    );

    // A second sync with the BARE spelling of the same URI is not a change:
    // convergent no-op, same revision, no new event.
    homeserver.put_record(
        &seller.pubky,
        "boots_01",
        listing_record_with_lock(1, &bare),
    );
    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::sync_command(&seller.pubky, "boots_01", 601),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "bare re-sync: {body}");
    assert_eq!(body["revision"], json!(1));
    assert_eq!(body["event_ids"], json!([]));

    // Any other scheme is still rejected with the existing error.
    homeserver.put_record(
        &seller.pubky,
        "boots_02",
        listing_record_with_lock(1, &format!("https://{bare}")),
    );
    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::sync_command(&seller.pubky, "boots_02", 602),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "https:// stays rejected: {body}"
    );
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
    assert_eq!(
        body["error"]["message"],
        json!("The seller's listing record carries an invalid Locks payment lock.")
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn sync_canonicalizes_a_lowercase_z32_lock_id(pool: PgPool) {
    let homeserver = Arc::new(SyncableLocksHomeserver::default());
    let app = test_app_with_homeserver(pool, homeserver.clone()).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let bare = lock_resource_for(&seller.pubky);
    let lowercase = bare.to_ascii_lowercase();

    homeserver.put_record(
        &seller.pubky,
        "boots_01",
        listing_record_with_lock(1, &lowercase),
    );
    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::sync_command(&seller.pubky, "boots_01", 603),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "lowercase lock id sync: {body}");
    let (stored,): (Option<String>,) =
        sqlx::query_as("SELECT digital_lock_policy_uri FROM listings WHERE aggregate_id = $1")
            .bind(format!("listing:{}_boots_01", seller.pubky))
            .fetch_one(&app.pool)
            .await
            .expect("listing row exists");
    assert_eq!(
        stored.as_deref(),
        Some(bare.as_str()),
        "listing sync persists the canonical uppercase Crockford lock id"
    );
}

// Legacy orders — and carts whose checkout saw zero or multiple distinct
// locks — carry no snapshot row: prepare refuses them statically rather
// than falling back to the mutable listing rows.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_refuses_a_payment_without_a_checkout_snapshot(pool: PgPool) {
    let (app, _fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    // Simulate a legacy order: its checkout predates the snapshot row.
    sqlx::query("DELETE FROM payment_locks_checkout_snapshots WHERE payment_id = $1::uuid")
        .bind(&order.payment_id)
        .execute(&app.pool)
        .await
        .expect("snapshot row deleted");

    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::prepare_locks_command(&order.payment_id, 520),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
    assert_eq!(
        body["error"]["message"],
        json!("The order has no seller-authored Locks payment lock snapshot.")
    );
    assert!(
        binding_outcomes(&app.pool, &order.payment_id)
            .await
            .is_empty(),
        "the refusal rolls back whole: no audit row"
    );
    assert_eq!(
        count(&app.pool, "SELECT COUNT(*) FROM payment_locks_correlations").await,
        0,
        "a snapshot-less payment never creates a correlation"
    );
}

// The snapshot is the sole authority (the round-cap cut): a payment whose
// economics drifted from the sealed checkout snapshot is refused
// statically BEFORE any authority row is created — here the exponent, the
// field a SAT/0 rail rebind rewrites.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_refuses_a_payment_whose_exponent_drifts_from_the_snapshot(pool: PgPool) {
    let (app, _fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    // Post-checkout, the payment's exponent no longer equals the sealed
    // checkout snapshot.
    sqlx::query("UPDATE payments SET exponent = 0 WHERE id = $1::uuid")
        .bind(&order.payment_id)
        .execute(&app.pool)
        .await
        .expect("payment exponent drifted");

    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::prepare_locks_command(&order.payment_id, 660),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
    assert_eq!(
        body["error"]["message"],
        json!("The checkout Locks snapshot does not match the payment.")
    );
    assert_eq!(
        count(&app.pool, "SELECT COUNT(*) FROM payment_locks_correlations").await,
        0,
        "no authority row is created on a mismatch"
    );
    assert!(
        binding_outcomes(&app.pool, &order.payment_id)
            .await
            .is_empty(),
        "the refusal rolls back whole"
    );
}

// The asset comparison, same authority rule: a payment whose asset no
// longer equals the sealed checkout snapshot is refused statically.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_refuses_a_payment_whose_asset_drifts_from_the_snapshot(pool: PgPool) {
    let (app, _fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    sqlx::query("UPDATE payments SET currency = 'SAT' WHERE id = $1::uuid")
        .bind(&order.payment_id)
        .execute(&app.pool)
        .await
        .expect("payment asset drifted");

    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::prepare_locks_command(&order.payment_id, 661),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
    assert_eq!(
        body["error"]["message"],
        json!("The checkout Locks snapshot does not match the payment.")
    );
    assert_eq!(
        count(&app.pool, "SELECT COUNT(*) FROM payment_locks_correlations").await,
        0,
        "no authority row is created on a mismatch"
    );
}

// A payment already bound to a non-Locks rail can never prepare Locks:
// the bitcoin bind marked the order and rewrote the payment to SAT/0, so
// the checkout snapshot no longer prices it. The refusal is static and
// creates no authority row.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_refuses_a_payment_prebound_to_the_bitcoin_rail(pool: PgPool) {
    let (app, _fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    // The bitcoin rail bind (payment_methods.rs): the order is marked and
    // the payment economics are rewritten to SAT/0.
    sqlx::query("UPDATE orders SET payment_method = 'bitcoin' WHERE id = $1::uuid")
        .bind(&order.order_id)
        .execute(&app.pool)
        .await
        .expect("order marked bitcoin-bound");
    sqlx::query("UPDATE payments SET amount_minor = 42_000, currency = 'SAT', exponent = 0 WHERE id = $1::uuid")
        .bind(&order.payment_id)
        .execute(&app.pool)
        .await
        .expect("payment rebound to SAT/0");

    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::prepare_locks_command(&order.payment_id, 662),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
    assert_eq!(
        body["error"]["message"],
        json!("The payment is already bound to a non-Locks payment rail.")
    );
    assert_eq!(
        count(&app.pool, "SELECT COUNT(*) FROM payment_locks_correlations").await,
        0,
        "no authority row is created for a bound payment"
    );
    assert!(
        binding_outcomes(&app.pool, &order.payment_id)
            .await
            .is_empty(),
        "the refusal rolls back whole"
    );
}

// The happy path under the sole-source rule: the prepared correlation's
// authority columns equal the verified checkout snapshot byte-for-byte —
// order, reader (buyer), recipient (creator/seller), amount, asset,
// exponent, criterion, and resource hash — and the sealed resource opens
// to exactly the snapshotted bytes.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn the_prepared_correlation_copies_the_verified_snapshot_byte_for_byte(pool: PgPool) {
    let (app, _fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::prepare_locks_command(&order.payment_id, 663),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "preparation: {body}");

    let snapshot: (
        uuid::Uuid,
        String,
        String,
        i64,
        String,
        i32,
        String,
        String,
        Vec<u8>,
    ) = sqlx::query_as(
        "SELECT order_id, expected_reader_pubky, expected_recipient_pubky, amount_minor, \
             asset, exponent, expected_resource_hash, criterion_id, expected_resource_ciphertext \
             FROM payment_locks_checkout_snapshots WHERE payment_id = $1::uuid",
    )
    .bind(&order.payment_id)
    .fetch_one(&app.pool)
    .await
    .expect("snapshot row exists");
    let correlation: (uuid::Uuid, String, String, i64, String, i32, String, String, String, Vec<u8>) =
        sqlx::query_as(
            "SELECT order_id, buyer_pubky, creator_pubky, amount_minor, asset, exponent, \
             expected_resource_hash, criterion_id, lock_resource_hash, expected_resource_ciphertext \
             FROM payment_locks_correlations WHERE payment_id = $1::uuid",
        )
        .bind(&order.payment_id)
        .fetch_one(&app.pool)
        .await
        .expect("correlation row exists");
    assert_eq!(correlation.0, snapshot.0, "order id from the snapshot");
    assert_eq!(correlation.1, snapshot.1, "reader from the snapshot");
    assert_eq!(correlation.2, snapshot.2, "recipient from the snapshot");
    assert_eq!(correlation.3, snapshot.3, "amount from the snapshot");
    assert_eq!(correlation.4, snapshot.4, "asset from the snapshot");
    assert_eq!(correlation.5, snapshot.5, "exponent from the snapshot");
    assert_eq!(
        correlation.6, snapshot.6,
        "expected resource hash from the snapshot"
    );
    assert_eq!(correlation.7, snapshot.7, "criterion from the snapshot");
    assert_eq!(
        correlation.8, snapshot.6,
        "the queryable hash is the snapshotted hash"
    );
    // The correlation's sealed resource opens to exactly the bytes the
    // checkout snapshot sealed (each under its own payment-bound domain).
    let keys = test_locks_keys();
    let payment_id = uuid::Uuid::parse_str(&order.payment_id).expect("payment id parses");
    let from_snapshot = keys
        .open_prepared_value(payment_id, b"locks-checkout-resource:", &snapshot.8)
        .expect("snapshot resource opens");
    let from_correlation = keys
        .open_prepared_value(payment_id, b"locks-resource:", &correlation.9)
        .expect("correlation resource opens");
    assert_eq!(from_correlation, from_snapshot);
}

// The creator swap: a document naming a different creator served at the
// seller's path is an identity mismatch and is refused at prepare.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_refuses_a_lock_document_with_a_swapped_creator(pool: PgPool) {
    let seller_key = common::random_keypair();
    let seller_pubky = seller_key.1.clone();
    let (_, other_pubky) = common::random_keypair();
    let mut swapped = lock_document_for(&seller_pubky, 13_700, "USD");
    swapped["creator"] = json!(other_pubky);
    let resource = lock_resource_for(&seller_pubky);
    let path = resource
        .strip_prefix(&seller_pubky)
        .expect("creator prefixes resource")
        .to_string();
    let app = test_app_with_lock_documents(
        pool,
        HashMap::from([((seller_pubky.clone(), path), swapped)]),
    )
    .await;
    let seller = TestActor {
        token: common::authenticate(&app, &seller_key.0).await,
        keypair: seller_key.0,
        pubky: seller_pubky,
    };
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;

    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::prepare_locks_command(&order.payment_id, 71),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
    assert_eq!(
        body["error"]["message"],
        json!("The seller's Locks document does not match the payment.")
    );
    assert_eq!(
        count(&app.pool, "SELECT COUNT(*) FROM payment_locks_correlations").await,
        0,
        "a creator mismatch never creates a correlation"
    );
}

/// A two-line Locks order: listings `boots_01` and `cap_01` (one unit
/// each) carry the same seller-authored lock, whose document prices the
/// whole cart (12_500 × 2 subtotal + 1_200 × 2 shipping = 27_400), so
/// prepare's snapshot and criterion checks pass and ONLY hold acquisition
/// can fail. Returns the order and the two listing aggregate ids in line
/// order.
#[allow(dead_code)]
async fn two_line_locks_order(
    app: &TestApp,
    seller: &TestActor,
    buyer: &TestActor,
    checkout_command_id: &str,
) -> (PendingOrder, String, String) {
    let resource = lock_resource_for_payment(&seller.pubky, 27_400, "USD");
    for (listing_id, command_number) in [("boots_01", 1_u64), ("cap_01", 2)] {
        let mut listing = register_listing_command(&seller.pubky, listing_id, 1, command_number);
        listing["payload"]["digital_lock"] = json!({
            "policyUri": resource,
            "criterionId": "paykit",
        });
        as_digital_locks_listing(&mut listing);
        let (status, body) = execute(app, &seller.token, &listing).await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    let listing_a = format!("listing:{}_boots_01", seller.pubky);
    let listing_b = format!("listing:{}_cap_01", seller.pubky);
    let checkout = as_digital_checkout(json!({
        "version": 1,
        "command_id": checkout_command_id,
        "aggregate_id": format!("checkout:{checkout_command_id}"),
        "expected_revision": 0,
        "issued_at": "2026-08-19T22:00:00.000Z",
        "kind": "checkout.create",
        "payload": {
            "lines": [
                { "listing_aggregate_id": listing_a, "expected_revision": 1, "quantity": 1 },
                { "listing_aggregate_id": listing_b, "expected_revision": 1, "quantity": 1 },
            ],
            "delivery_address": {
                "name": "Alice Buyer",
                "line1": "1 Market Street",
                "line2": "",
                "city": "New York",
                "region": "NY",
                "postal_code": "10001",
                "country_code": "US",
            },
            "guarantee_policy_version": 1,
        },
    }));
    let (status, body) = execute(app, &buyer.token, &checkout).await;
    assert_eq!(status, StatusCode::OK, "two-line checkout: {body}");
    let order = PendingOrder {
        order_id: body["result"]["orders"][0]["id"]
            .as_str()
            .expect("order id")
            .to_string(),
        payment_id: body["result"]["payments"][0]["id"]
            .as_str()
            .expect("payment id")
            .to_string(),
    };
    (order, listing_a, listing_b)
}

/// The listing inventory facts a refusing prepare must never mutate.
async fn listing_facts(pool: &PgPool, aggregate_id: &str) -> (String, i64, i64, i64) {
    sqlx::query_as(
        "SELECT state, available_quantity, reserved_quantity, server_revision \
         FROM listings WHERE aggregate_id = $1",
    )
    .bind(aggregate_id)
    .fetch_one(pool)
    .await
    .expect("listing row exists")
}

/// The order hold facts a refusing prepare must never mutate.
#[allow(dead_code)]
async fn order_facts(
    pool: &PgPool,
    order_id: &str,
) -> (String, bool, Option<chrono::DateTime<chrono::Utc>>, i64) {
    sqlx::query_as(
        "SELECT state, stock_held, hold_expires_at, revision FROM orders WHERE id = $1::uuid",
    )
    .bind(order_id)
    .fetch_one(pool)
    .await
    .expect("order row exists")
}

fn two_line_checkout_json(
    command_id: &str,
    listing_a: &str,
    listing_b: &str,
    rev_a: i64,
    rev_b: i64,
) -> Value {
    as_digital_checkout(json!({
        "version": 1,
        "command_id": command_id,
        "aggregate_id": format!("checkout:{command_id}"),
        "expected_revision": 0,
        "issued_at": "2026-08-19T22:00:00.000Z",
        "kind": "checkout.create",
        "payload": {
            "lines": [
                { "listing_aggregate_id": listing_a, "expected_revision": rev_a, "quantity": 1 },
                { "listing_aggregate_id": listing_b, "expected_revision": rev_b, "quantity": 1 },
            ],
            "delivery_address": {
                "name": "Alice Buyer",
                "line1": "1 Market Street",
                "line2": "",
                "city": "New York",
                "region": "NY",
                "postal_code": "10001",
                "country_code": "US",
            },
            "guarantee_policy_version": 1,
        },
    }))
}

async fn mark_listing_held(pool: &PgPool, aggregate_id: &str) {
    sqlx::query(
        "UPDATE listings SET state = 'reserved', available_quantity = 0, reserved_quantity = 1, \
         server_revision = server_revision + 1, updated_at = now() WHERE aggregate_id = $1",
    )
    .bind(aggregate_id)
    .execute(pool)
    .await
    .expect("listing reserved");
}

async fn restock_held_listing(pool: &PgPool, aggregate_id: &str) {
    sqlx::query(
        "UPDATE listings SET state = 'available', available_quantity = 1, reserved_quantity = 0, \
         server_revision = server_revision + 1, updated_at = now() WHERE aggregate_id = $1",
    )
    .bind(aggregate_id)
    .execute(pool)
    .await
    .expect("listing restocks");
}

// Checkout now acquires the hold. A two-line cart whose SECOND line is
// already reserved refuses before any listing mutation, and the rollback
// leaves every listing, order, payment, correlation, and outcome fact
// exactly as it was.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_failed_hold_acquisition_rolls_back_every_mutation(pool: PgPool) {
    let seller_key = common::random_keypair();
    let seller_pubky = seller_key.1.clone();
    let resource = lock_resource_for_payment(&seller_pubky, 27_400, "USD");
    let path = resource
        .strip_prefix(&seller_pubky)
        .expect("creator prefixes resource")
        .to_string();
    let app = test_app_with_lock_documents(
        pool,
        HashMap::from([(
            (seller_pubky.clone(), path),
            lock_document_for(&seller_pubky, 27_400, "USD"),
        )]),
    )
    .await;
    let seller = TestActor {
        token: common::authenticate(&app, &seller_key.0).await,
        keypair: seller_key.0,
        pubky: seller_pubky,
    };
    let buyer = new_actor(&app).await;
    for (listing_id, command_number) in [("boots_01", 1_u64), ("cap_01", 2)] {
        let mut listing = register_listing_command(&seller.pubky, listing_id, 1, command_number);
        listing["payload"]["digital_lock"] = json!({
            "policyUri": resource,
            "criterionId": "paykit",
        });
        as_digital_locks_listing(&mut listing);
        let (status, body) = execute(&app, &seller.token, &listing).await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    let listing_a = format!("listing:{}_boots_01", seller.pubky);
    let listing_b = format!("listing:{}_cap_01", seller.pubky);
    mark_listing_held(&app.pool, &listing_b).await;

    let listing_a_before = listing_facts(&app.pool, &listing_a).await;
    let listing_b_before = listing_facts(&app.pool, &listing_b).await;

    let (status, body) = execute(
        &app,
        &buyer.token,
        &two_line_checkout_json(
            &common::indexed_command_id(0x8004, 1),
            &listing_a,
            &listing_b,
            1,
            listing_b_before.3,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
    assert_eq!(
        body["error"]["message"],
        json!("Another buyer's payment is holding this item. If it isn't completed in time, the item restocks.")
    );
    assert_eq!(listing_facts(&app.pool, &listing_a).await, listing_a_before);
    assert_eq!(listing_facts(&app.pool, &listing_b).await, listing_b_before);
    assert_eq!(
        count(&app.pool, "SELECT COUNT(*) FROM orders").await,
        0,
        "no order"
    );
    assert_eq!(
        count(&app.pool, "SELECT COUNT(*) FROM payments").await,
        0,
        "no payment"
    );
    assert_eq!(
        count(&app.pool, "SELECT COUNT(*) FROM payment_locks_correlations").await,
        0,
        "no correlation"
    );
    assert_eq!(
        count(
            &app.pool,
            "SELECT COUNT(*) FROM payment_locks_binding_outcomes"
        )
        .await,
        0,
        "no outcome row"
    );
    assert_eq!(
        count(
            &app.pool,
            "SELECT COUNT(*) FROM payment_locks_checkout_snapshots"
        )
        .await,
        0,
        "no checkout snapshot"
    );

    restock_held_listing(&app.pool, &listing_b).await;
    let listing_b_restocked = listing_facts(&app.pool, &listing_b).await;
    let (status, body) = execute(
        &app,
        &buyer.token,
        &two_line_checkout_json(
            &common::indexed_command_id(0x8004, 3),
            &listing_a,
            &listing_b,
            listing_a_before.3,
            listing_b_restocked.3,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "checkout after restock: {body}");
    let payment_id = body["result"]["payments"][0]["id"]
        .as_str()
        .expect("payment id")
        .to_string();
    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::prepare_locks_command(&payment_id, 641),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "prepare after restock: {body}");
}

// Twenty-five concurrent REFUSING checkouts against a pool capped at
// TWENTY connections all complete — no acquisition timeout, no starvation —
// and every one rolls back whole. Afterwards a fresh checkout+prepare
// succeeds.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn refused_locks_commands_need_no_second_pool_connection(pool: PgPool) {
    let seller_key = common::random_keypair();
    let seller_pubky = seller_key.1.clone();
    let resource = lock_resource_for_payment(&seller_pubky, 27_400, "USD");
    let path = resource
        .strip_prefix(&seller_pubky)
        .expect("creator prefixes resource")
        .to_string();
    let capped = sqlx::postgres::PgPoolOptions::new()
        .max_connections(20)
        .connect_with(pool.connect_options().as_ref().clone())
        .await
        .expect("capped pool connects");
    let app = test_app_with_homeserver(
        capped,
        Arc::new(ScriptedLocksHomeserver {
            documents: HashMap::from([(
                (seller_pubky.clone(), path),
                lock_document_for(&seller_pubky, 27_400, "USD"),
            )]),
        }),
    )
    .await;
    let seller = TestActor {
        token: common::authenticate(&app, &seller_key.0).await,
        keypair: seller_key.0,
        pubky: seller_pubky,
    };
    let buyer = new_actor(&app).await;
    for (listing_id, command_number) in [("boots_01", 1_u64), ("cap_01", 2)] {
        let mut listing = register_listing_command(&seller.pubky, listing_id, 1, command_number);
        listing["payload"]["digital_lock"] = json!({
            "policyUri": resource,
            "criterionId": "paykit",
        });
        as_digital_locks_listing(&mut listing);
        let (status, body) = execute(&app, &seller.token, &listing).await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    let listing_a = format!("listing:{}_boots_01", seller.pubky);
    let listing_b = format!("listing:{}_cap_01", seller.pubky);
    mark_listing_held(&app.pool, &listing_b).await;
    let listing_b_rev = listing_facts(&app.pool, &listing_b).await.3;

    let mut tasks = Vec::new();
    for command_number in 600..625u64 {
        let router = app.router.clone();
        let token = buyer.token.clone();
        let command = two_line_checkout_json(
            &common::indexed_command_id(0x8004, command_number),
            &listing_a,
            &listing_b,
            1,
            listing_b_rev,
        );
        tasks.push(tokio::spawn(async move {
            send(router, "POST", "/v1/commands", Some(&token), &command).await
        }));
    }
    for task in tasks {
        let (status, body) = task.await.expect("command task joins");
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["error"]["code"], json!("INVALID_STATE"), "{body}");
    }

    assert_eq!(
        count(
            &app.pool,
            "SELECT COUNT(*) FROM payment_locks_binding_outcomes"
        )
        .await,
        0,
        "refusing commands write no rows"
    );
    assert_eq!(
        count(&app.pool, "SELECT COUNT(*) FROM payment_locks_correlations").await,
        0,
        "no partial correlation"
    );
    assert_eq!(
        listing_facts(&app.pool, &listing_a).await,
        ("available".to_string(), 1, 0, 1),
        "no partial listing mutation: line one was never debited"
    );
    assert_eq!(
        count(&app.pool, "SELECT COUNT(*) FROM orders").await,
        0,
        "no order survived the storm"
    );

    restock_held_listing(&app.pool, &listing_b).await;
    let listing_b_restocked = listing_facts(&app.pool, &listing_b).await;
    let (status, body) = execute(
        &app,
        &buyer.token,
        &two_line_checkout_json(
            &common::indexed_command_id(0x8004, 700),
            &listing_a,
            &listing_b,
            1,
            listing_b_restocked.3,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "checkout after the storm: {body}");
    let payment_id = body["result"]["payments"][0]["id"]
        .as_str()
        .expect("payment id")
        .to_string();
    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::prepare_locks_command(&payment_id, 701),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "prepare after the storm: {body}");
}

// ---------------------------------------------------------------------------
// Lock asset = price denomination (ben-kaufman, B8). The seller's lock names the
// unit the listing is PRICED in, mapped through an explicit table (USD/2 ->
// USD cents, BTC/8 and SAT/0 -> BTC sats), never the rail the buyer pays on.
// ---------------------------------------------------------------------------

const DENOMINATED_SHIPPING_MINOR: i64 = 1_200;

/// A Locks order for a listing priced at `unit_minor` in `currency` /
/// `exponent` (shipping adds [`DENOMINATED_SHIPPING_MINOR`] in the same
/// unit), whose seller-authored lock is `lock_asset` / `lock_amount`.
/// Returns the app, the buyer, the pending order and the order total.
async fn denominated_locks_order(
    pool: PgPool,
    currency: &str,
    exponent: i32,
    unit_minor: i64,
    lock_asset: &str,
    lock_amount: Option<i64>,
) -> (TestApp, TestActor, PendingOrder, i64) {
    denominated_locks_order_under(
        pool,
        LOCKS_CONTENT_LOCK_PREFIX,
        currency,
        exponent,
        unit_minor,
        lock_asset,
        lock_amount,
    )
    .await
}

/// [`denominated_locks_order`] with the seller's lock published, and its
/// policy URI written, under the content-lock `prefix`.
async fn denominated_locks_order_under(
    pool: PgPool,
    prefix: &str,
    currency: &str,
    exponent: i32,
    unit_minor: i64,
    lock_asset: &str,
    lock_amount: Option<i64>,
) -> (TestApp, TestActor, PendingOrder, i64) {
    let total = unit_minor + DENOMINATED_SHIPPING_MINOR;
    let lock_amount = lock_amount.unwrap_or(total);
    let seller_key = common::random_keypair();
    let seller_pubky = seller_key.1.clone();
    let resource = lock_resource_for_payment(&seller_pubky, lock_amount, lock_asset).replacen(
        LOCKS_CONTENT_LOCK_PREFIX,
        prefix,
        1,
    );
    let path = resource
        .strip_prefix(&seller_pubky)
        .expect("creator prefixes resource")
        .to_string();
    let app = test_app_with_lock_documents(
        pool,
        HashMap::from([(
            (seller_pubky.clone(), path),
            lock_document_for(&seller_pubky, lock_amount, lock_asset),
        )]),
    )
    .await;
    let seller = TestActor {
        token: common::authenticate(&app, &seller_key.0).await,
        keypair: seller_key.0,
        pubky: seller_pubky,
    };
    let buyer = new_actor(&app).await;

    // Registration refuses a Locks price outside USD/2, BTC/8 and SAT/0
    // (`locks_currency_unsupported`), so a denomination the Lock Server
    // cannot count reaches prepare only through a row written around the
    // registry. Register the same listing in USD and rewrite its price
    // denomination, to keep prepare's own refusal under test.
    let registrable = marketplace_domain::Currency::for_money(currency, exponent)
        .is_some_and(marketplace_domain::Currency::locks_supported);
    let (registered_currency, registered_exponent) = if registrable {
        (currency, exponent)
    } else {
        ("USD", 2)
    };
    let mut listing = register_command(&seller.pubky, 1);
    listing["payload"]["unit_price"] = json!({
        "amount_minor": unit_minor,
        "currency": registered_currency,
        "exponent": registered_exponent,
    });
    listing["payload"]["shipping_minor"] = json!(DENOMINATED_SHIPPING_MINOR);
    listing["payload"]["digital_lock"] = json!({
        "policyUri": resource,
        "criterionId": "paykit",
    });
    as_digital_locks_listing(&mut listing);
    let (status, body) = execute(&app, &seller.token, &listing).await;
    assert_eq!(status, StatusCode::OK, "register fixture failed: {body}");
    if !registrable {
        sqlx::query(
            "UPDATE listings SET unit_price_currency = $2, unit_price_exponent = $3 \
             WHERE aggregate_id = $1",
        )
        .bind(format!("listing:{}_boots_01", seller.pubky))
        .bind(currency)
        .bind(exponent)
        .execute(&app.pool)
        .await
        .expect("listing denomination rewritten");
    }
    let (status, body) = execute(
        &app,
        &buyer.token,
        &as_digital_checkout(common::checkout_command(&seller.pubky)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "checkout fixture failed: {body}");
    let order = PendingOrder {
        order_id: body["result"]["orders"][0]["id"]
            .as_str()
            .expect("order id present")
            .to_string(),
        payment_id: body["result"]["payments"][0]["id"]
            .as_str()
            .expect("payment id present")
            .to_string(),
    };
    (app, buyer, order, total)
}

/// Prepare succeeds and the correlation copies the checkout snapshot's
/// price denomination and amount (the snapshot is the sole source).
async fn assert_prepare_accepts(
    app: &TestApp,
    buyer: &TestActor,
    order: &PendingOrder,
    currency: &str,
    exponent: i32,
    total: i64,
) {
    let snapshot: (i64, String, i32) = sqlx::query_as(
        "SELECT amount_minor, asset, exponent FROM payment_locks_checkout_snapshots \
         WHERE payment_id = $1::uuid",
    )
    .bind(&order.payment_id)
    .fetch_one(&app.pool)
    .await
    .expect("snapshot row exists");
    assert_eq!(snapshot, (total, currency.to_string(), exponent));
    let (status, body) = execute(
        app,
        &buyer.token,
        &common::prepare_locks_command(&order.payment_id, 700),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "preparation: {body}");
    let correlation: (i64, String, i32) = sqlx::query_as(
        "SELECT amount_minor, asset, exponent FROM payment_locks_correlations \
         WHERE payment_id = $1::uuid",
    )
    .bind(&order.payment_id)
    .fetch_one(&app.pool)
    .await
    .expect("correlation row exists");
    assert_eq!(correlation, snapshot);
    let (_, adapter, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(adapter, "locks");
}

/// Prepare is refused with the lock-document refusal and creates nothing.
async fn assert_prepare_refuses_the_lock(app: &TestApp, buyer: &TestActor, order: &PendingOrder) {
    let (status, body) = execute(
        app,
        &buyer.token,
        &common::prepare_locks_command(&order.payment_id, 701),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
    assert_eq!(
        body["error"]["message"],
        json!("The seller's Locks document does not match the payment.")
    );
    assert_eq!(
        count(&app.pool, "SELECT COUNT(*) FROM payment_locks_correlations").await,
        0,
        "a refused lock never creates a correlation"
    );
    assert!(
        binding_outcomes(&app.pool, &order.payment_id)
            .await
            .is_empty(),
        "the refusal rolls back whole"
    );
    let (_, adapter, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(adapter, "sandbox", "the payment adapter is untouched");
}

// Pins the existing Bitcoin-denominated case: a BTC/8 listing with a BTC
// lock counts sats on both sides, as it did before the explicit map.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_accepts_a_btc8_listing_with_a_btc_lock(pool: PgPool) {
    let (app, buyer, order, total) =
        denominated_locks_order(pool, "BTC", 8, 100_000, "BTC", None).await;
    assert_prepare_accepts(&app, &buyer, &order, "BTC", 8, total).await;
}

// A SAT/0 listing is the same denomination as BTC/8 (one sat): it maps to
// the BTC lock unit instead of being refused for naming a different asset.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_accepts_a_sat0_listing_with_a_btc_lock(pool: PgPool) {
    let (app, buyer, order, total) =
        denominated_locks_order(pool, "SAT", 0, 100_000, "BTC", None).await;
    assert_prepare_accepts(&app, &buyer, &order, "SAT", 0, total).await;
}

// The USD case every existing suite relies on, pinned next to the new ones
// with the correlation assertions.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_accepts_a_usd2_listing_with_a_usd_lock(pool: PgPool) {
    let (app, buyer, order, total) =
        denominated_locks_order(pool, "USD", 2, 12_500, "USD", None).await;
    assert_eq!(total, 13_700);
    assert_prepare_accepts(&app, &buyer, &order, "USD", 2, total).await;
}

// Upstream Locks v0.1.0-rc10 publishes content locks under `/pub/app.locks/`
// (pubky/locks#50). Prepare accepts that resource and fetches the document
// there: the scripted homeserver serves it at no other path.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_accepts_a_lock_published_under_the_upstream_prefix(pool: PgPool) {
    let (app, buyer, order, total) = denominated_locks_order_under(
        pool,
        UPSTREAM_LOCKS_CONTENT_LOCK_PREFIX,
        "USD",
        2,
        12_500,
        "USD",
        None,
    )
    .await;
    assert_prepare_accepts(&app, &buyer, &order, "USD", 2, total).await;
}

// USDT never grants access (locks#73) and Shop listings are never priced in
// USDT, so a USDT lock matches no listing denomination, whether its amount
// is the listing's own minor units or the 1:1 parity millionths.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_refuses_a_usdt_lock_on_a_usd2_listing(pool: PgPool) {
    let (app, buyer, order, _total) =
        denominated_locks_order(pool, "USD", 2, 12_500, "USDT", Some(13_700)).await;
    assert_prepare_refuses_the_lock(&app, &buyer, &order).await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_refuses_a_usdt_parity_lock_on_a_usd2_listing(pool: PgPool) {
    let (app, buyer, order, _total) =
        denominated_locks_order(pool, "USD", 2, 12_500, "USDT", Some(137_000_000)).await;
    assert_prepare_refuses_the_lock(&app, &buyer, &order).await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_refuses_a_usdt_lock_on_a_btc8_listing(pool: PgPool) {
    let (app, buyer, order, _total) =
        denominated_locks_order(pool, "BTC", 8, 100_000, "USDT", None).await;
    assert_prepare_refuses_the_lock(&app, &buyer, &order).await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_refuses_a_usdt_lock_on_a_sat0_listing(pool: PgPool) {
    let (app, buyer, order, _total) =
        denominated_locks_order(pool, "SAT", 0, 100_000, "USDT", None).await;
    assert_prepare_refuses_the_lock(&app, &buyer, &order).await;
}

// The lock must name the listing's own denomination: a USD listing never
// matches a BTC lock (or the reverse) even at an equal number.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_refuses_a_btc_lock_on_a_usd2_listing(pool: PgPool) {
    let (app, buyer, order, _total) =
        denominated_locks_order(pool, "USD", 2, 12_500, "BTC", None).await;
    assert_prepare_refuses_the_lock(&app, &buyer, &order).await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_refuses_a_usd_lock_on_a_btc8_listing(pool: PgPool) {
    let (app, buyer, order, _total) =
        denominated_locks_order(pool, "BTC", 8, 100_000, "USD", None).await;
    assert_prepare_refuses_the_lock(&app, &buyer, &order).await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_refuses_a_usd_lock_on_a_sat0_listing(pool: PgPool) {
    let (app, buyer, order, _total) =
        denominated_locks_order(pool, "SAT", 0, 100_000, "USD", None).await;
    assert_prepare_refuses_the_lock(&app, &buyer, &order).await;
}

// "SAT" is not a Locks asset (Locks counts sats under BTC), so a lock that
// names it is never the mapped unit of a SAT/0 listing.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_refuses_a_sat_named_lock_on_a_sat0_listing(pool: PgPool) {
    let (app, buyer, order, _total) =
        denominated_locks_order(pool, "SAT", 0, 100_000, "SAT", None).await;
    assert_prepare_refuses_the_lock(&app, &buyer, &order).await;
}

// The amount still has to be exact in the mapped unit.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_refuses_a_btc_lock_with_a_different_sat_amount(pool: PgPool) {
    let (app, buyer, order, total) =
        denominated_locks_order(pool, "SAT", 0, 100_000, "BTC", Some(100_000 + 1_200 + 1)).await;
    assert_eq!(total, 101_200);
    assert_prepare_refuses_the_lock(&app, &buyer, &order).await;
}

// A denomination with no Locks unit (an exponent the currency never uses, or
// a currency Locks does not count) is refused instead of compared by string.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_refuses_a_usd_listing_with_a_non_cent_exponent(pool: PgPool) {
    let (app, buyer, order, _total) =
        denominated_locks_order(pool, "USD", 3, 12_500, "USD", None).await;
    assert_prepare_refuses_the_lock(&app, &buyer, &order).await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_refuses_a_listing_priced_in_a_currency_locks_does_not_count(pool: PgPool) {
    let (app, buyer, order, _total) =
        denominated_locks_order(pool, "EUR", 2, 12_500, "EUR", None).await;
    assert_prepare_refuses_the_lock(&app, &buyer, &order).await;
}

// The price of record is the immutable `merchandise_*` triple. If it no
// longer equals the sealed snapshot, prepare refuses statically before any
// authority row exists, even when the payment's own economics still equal
// the snapshot.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn prepare_refuses_a_payment_whose_price_of_record_drifts_from_the_snapshot(pool: PgPool) {
    let (app, _fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    sqlx::query("UPDATE payments SET merchandise_currency = 'BTC' WHERE id = $1::uuid")
        .bind(&order.payment_id)
        .execute(&app.pool)
        .await
        .expect("price of record drifted");

    let (status, body) = execute(
        &app,
        &buyer.token,
        &common::prepare_locks_command(&order.payment_id, 702),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
    assert_eq!(
        body["error"]["message"],
        json!("The checkout Locks snapshot does not match the payment.")
    );
    assert_eq!(
        count(&app.pool, "SELECT COUNT(*) FROM payment_locks_correlations").await,
        0,
        "no authority row is created on a mismatch"
    );
}

// Checkout seals the price of record, not whatever the mutable payment
// columns hold: the snapshot's economics equal `merchandise_*`.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn checkout_snapshots_the_merchandise_denomination(pool: PgPool) {
    let (app, _buyer, order, total) =
        denominated_locks_order(pool, "SAT", 0, 100_000, "BTC", None).await;
    let (matches,): (bool,) = sqlx::query_as(
        "SELECT s.amount_minor = p.merchandise_amount_minor \
             AND s.asset = p.merchandise_currency \
             AND s.exponent = p.merchandise_exponent \
         FROM payment_locks_checkout_snapshots s JOIN payments p ON p.id = s.payment_id \
         WHERE s.payment_id = $1::uuid",
    )
    .bind(&order.payment_id)
    .fetch_one(&app.pool)
    .await
    .expect("snapshot joins its payment");
    assert!(matches);
    let (amount,): (i64,) =
        sqlx::query_as("SELECT merchandise_amount_minor FROM payments WHERE id = $1::uuid")
            .bind(&order.payment_id)
            .fetch_one(&app.pool)
            .await
            .expect("payment row exists");
    assert_eq!(amount, total);
}

/// One unit of a digital Locks listing `listing_id`, checked out by `buyer`
/// without an address and registered against `bundle_id`. Every command
/// number is derived from `n`, so several orders coexist in one test.
async fn registered_digital_locks_order(
    app: &TestApp,
    seller: &TestActor,
    buyer: &TestActor,
    listing_id: &str,
    bundle_id: &str,
    n: u64,
) -> PendingOrder {
    registered_digital_locks_order_with_reference(app, seller, buyer, listing_id, bundle_id, n)
        .await
        .0
}

/// [`registered_digital_locks_order`], also returning the `client_reference`
/// the buyer received in the `payment.prepare_locks` response: the value the
/// Shop submits to the Lock Server inside the proof bundle.
async fn registered_digital_locks_order_with_reference(
    app: &TestApp,
    seller: &TestActor,
    buyer: &TestActor,
    listing_id: &str,
    bundle_id: &str,
    n: u64,
) -> (PendingOrder, String) {
    let mut listing = register_listing_command(&seller.pubky, listing_id, 1, n);
    listing["payload"]["digital_lock"] = json!({
        "policyUri": lock_resource_for(&seller.pubky),
        "criterionId": "paykit",
    });
    as_digital_locks_listing(&mut listing);
    let (status, body) = execute(app, &seller.token, &listing).await;
    assert_eq!(status, StatusCode::OK, "register {listing_id}: {body}");

    let mut checkout = checkout_command_with_id(
        &seller.pubky,
        &format!("00000000-0000-4000-8000-{:012x}", 0x9000 + n),
    );
    checkout["payload"]["lines"][0]["listing_aggregate_id"] =
        json!(format!("listing:{}_{listing_id}", seller.pubky));
    let (status, body) = execute(app, &buyer.token, &as_digital_checkout(checkout)).await;
    assert_eq!(status, StatusCode::OK, "checkout {listing_id}: {body}");
    let order = PendingOrder {
        order_id: body["result"]["orders"][0]["id"]
            .as_str()
            .expect("order id")
            .to_string(),
        payment_id: body["result"]["payments"][0]["id"]
            .as_str()
            .expect("payment id")
            .to_string(),
    };

    let mut prepare = payment_command(&order.payment_id, 1, "prepare_locks", 0, 0x9100 + n);
    prepare["kind"] = json!("payment.prepare_locks");
    prepare["payload"] = json!({ "payment_id": order.payment_id });
    let (status, body) = execute(app, &buyer.token, &prepare).await;
    assert_eq!(status, StatusCode::OK, "prepare {listing_id}: {body}");
    let client_reference = body["result"]["client_reference"]
        .as_str()
        .expect("the buyer receives the minted client reference")
        .to_string();
    let (status, body) = execute(
        app,
        &buyer.token,
        &register_locks_command(
            &order.payment_id,
            2,
            bundle_id,
            &lock_resource_for(&seller.pubky),
            0x9200 + n,
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "register_locks {listing_id}: {body}"
    );
    (order, client_reference)
}

/// Makes confirming exactly `order_id` fail inside the confirmation
/// transaction: the receipt every confirmation issues is refused.
async fn refuse_receipt_for(pool: &PgPool, order_id: &str) {
    sqlx::raw_sql(&format!(
        "CREATE FUNCTION test_refuse_receipt() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN RAISE EXCEPTION 'receipt store unavailable'; END $$; \
         CREATE TRIGGER test_refuse_receipt BEFORE INSERT ON receipts \
         FOR EACH ROW WHEN (NEW.order_id = '{order_id}'::uuid) \
         EXECUTE FUNCTION test_refuse_receipt();"
    ))
    .execute(pool)
    .await
    .expect("install failing trigger");
}

async fn repair_receipt_store(pool: &PgPool) {
    sqlx::raw_sql(
        "DROP TRIGGER test_refuse_receipt ON receipts; DROP FUNCTION test_refuse_receipt();",
    )
    .execute(pool)
    .await
    .expect("remove failing trigger");
}

// The worker path: a confirmation that fails inside its transaction rolls the
// whole confirmation back and fails only that item — the pass still returns
// Ok instead of killing the worker loop. Once the fault clears, the next pass
// (after the claim and lease deferrals elapse) confirms the payment.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn worker_survives_a_digital_locks_confirmation_that_fails(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order =
        registered_digital_locks_order(&app, &seller, &buyer, "boots_01", TEST_BUNDLE_ID, 0x801)
            .await;
    refuse_receipt_for(&app.pool, &order.order_id).await;
    fake.complete_matching(&app.pool, TEST_BUNDLE_ID, &order.payment_id)
        .await;

    let summary = run_once(&app.state, Uuid::new_v4(), app.clock.now())
        .await
        .expect("the pass logs the failed item instead of failing the tick");
    assert_eq!(
        summary.locks_completions_applied, 0,
        "the failed item is not applied"
    );
    assert_eq!(
        order_state(&app.pool, &order.order_id).await,
        "pending_payment",
        "the confirmation rolled back"
    );
    let (state, adapter, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(
        (state.as_str(), adapter.as_str()),
        ("awaiting_entitlement", "locks")
    );
    assert_eq!(count(&app.pool, "SELECT COUNT(*) FROM receipts").await, 0);

    repair_receipt_store(&app.pool).await;
    app.clock.advance_seconds(61);
    let summary = run_once(&app.state, Uuid::new_v4(), app.clock.now())
        .await
        .expect("the worker loop continues after the failed pass");
    assert_eq!(summary.locks_completions_applied, 1, "payment confirmed");
    assert_eq!(order_state(&app.pool, &order.order_id).await, "paid");
    assert_eq!(count(&app.pool, "SELECT COUNT(*) FROM receipts").await, 1);
}

// Two claimed correlations in one tick: the FIRST fails (its confirmation is
// refused inside the transaction), the SECOND still confirms in the same pass
// — a per-item error is logged, never head-of-line for the rest of the batch —
// and the task lease is released for the next holder.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_failed_claimed_digital_locks_item_does_not_stall_the_rest_of_the_batch(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let failing =
        registered_digital_locks_order(&app, &seller, &buyer, "boots_01", TEST_BUNDLE_ID, 0x851)
            .await;
    let healthy =
        registered_digital_locks_order(&app, &seller, &buyer, "boots_02", OTHER_BUNDLE_ID, 0x852)
            .await;
    refuse_receipt_for(&app.pool, &failing.order_id).await;
    for (bundle, payment_id) in [
        (TEST_BUNDLE_ID, &failing.payment_id),
        (OTHER_BUNDLE_ID, &healthy.payment_id),
    ] {
        fake.complete_matching(&app.pool, bundle, payment_id).await;
    }
    // Deterministic claim order (last_checked_at ASC): the FAILING correlation
    // is claimed first, well past the poll interval.
    for (order, age_seconds) in [(&failing, 3600), (&healthy, 1800)] {
        sqlx::query(
            "UPDATE payment_locks_correlations SET last_checked_at = $2 WHERE order_id = $1::uuid",
        )
        .bind(&order.order_id)
        .bind(app.clock.now() - chrono::Duration::seconds(age_seconds))
        .execute(&app.pool)
        .await
        .expect("age the claim");
    }

    let summary = run_once(&app.state, Uuid::new_v4(), app.clock.now())
        .await
        .expect("one bad item does not fail the tick");
    assert_eq!(
        summary.locks_completions_applied, 1,
        "the healthy item confirms in the same tick as the failing one"
    );
    assert_eq!(
        order_state(&app.pool, &failing.order_id).await,
        "pending_payment",
        "the failing item's confirmation rolled back"
    );
    assert_eq!(
        order_state(&app.pool, &healthy.order_id).await,
        "paid",
        "the healthy item confirmed"
    );
    assert_eq!(
        count(&app.pool, "SELECT COUNT(*) FROM receipts").await,
        1,
        "only the healthy order was issued a receipt"
    );

    assert!(
        try_acquire_lease(
            &app.pool,
            workers::TASK_LOCKS_VERIFICATION,
            Uuid::new_v4(),
            app.clock.now(),
            30,
        )
        .await
        .expect("lease query runs"),
        "the verification lease is free right after the pass"
    );
}

// A Locks order is paid when the Lock Server reports the lifecycle completed:
// the Lock Server issues the unlock itself, so by the time the service sees the
// completion the buyer already has the content. The service cannot hold what it
// does not release, so the seller's Bitcoin confirmation option (legal plan B4)
// does not apply to a Locks order, and the documentation says so.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_sellers_bitcoin_confirmation_option_does_not_hold_a_locks_order(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    sqlx::query("UPDATE orders SET seller_confirms_bitcoin = TRUE WHERE id = $1::uuid")
        .bind(&order.order_id)
        .execute(&app.pool)
        .await
        .expect("opt the seller in");
    fake.complete_matching(&app.pool, TEST_BUNDLE_ID, &order.payment_id)
        .await;

    let summary = run_once(&app.state, Uuid::new_v4(), app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.locks_completions_applied, 1);
    assert_eq!(order_state(&app.pool, &order.order_id).await, "paid");
}

// ---------------------------------------------------------------------------
// Client binding: a completed task confirms a payment only when its echoed
// `client_binding` carries the reference minted for that payment, the lock
// resource and the criterion the payment was prepared against.
// ---------------------------------------------------------------------------

/// A 26-character Crockford bundle id distinct per `index` (0 to 31).
fn bundle_id_with(index: u32) -> String {
    const CROCKFORD: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    format!(
        "{}00G40R40M30E209185GR38E1W",
        char::from(CROCKFORD[index as usize])
    )
}

/// The binding a Lock Server echoes for a bundle the Shop submitted with
/// `client_reference` for `seller`'s test lock.
fn echoed_binding(seller: &TestActor, client_reference: &str) -> LocksClientBinding {
    LocksClientBinding {
        client_reference: client_reference.to_string(),
        pubky_lock_resource: format!("pubky{}", lock_resource_for(&seller.pubky)),
        criterion_ids: vec!["paykit".to_string()],
    }
}

async fn correlation_outcome(pool: &PgPool, payment_id: &str) -> (String, Option<String>) {
    sqlx::query_as(
        "SELECT verification_state, last_observed_status FROM payment_locks_correlations \
         WHERE payment_id = $1::uuid",
    )
    .bind(payment_id)
    .fetch_one(pool)
    .await
    .expect("correlation row exists")
}

async fn binding_observations(pool: &PgPool, payment_id: &str) -> Vec<(String, String)> {
    sqlx::query_as(
        "SELECT o.observed_status, o.outcome FROM payment_locks_observations o \
         JOIN payment_locks_correlations c ON c.id = o.correlation_id \
         WHERE c.payment_id = $1::uuid AND o.outcome LIKE 'binding_%' ORDER BY o.id",
    )
    .bind(payment_id)
    .fetch_all(pool)
    .await
    .expect("observations listed")
}

async fn confirmation_events(pool: &PgPool) -> i64 {
    count(
        pool,
        "SELECT COUNT(*) FROM events WHERE kind = 'payment.confirmed'",
    )
    .await
}

async fn manual_review_events(pool: &PgPool) -> i64 {
    count(
        pool,
        "SELECT COUNT(*) FROM events WHERE kind = 'payment.manual_review'",
    )
    .await
}

/// Every observation row of `payment_id`'s correlation, oldest first.
async fn observation_history(pool: &PgPool, payment_id: &str) -> Vec<(String, String)> {
    sqlx::query_as(
        "SELECT o.observed_status, o.outcome FROM payment_locks_observations o \
         JOIN payment_locks_correlations c ON c.id = o.correlation_id \
         WHERE c.payment_id = $1::uuid ORDER BY o.id",
    )
    .bind(payment_id)
    .fetch_all(pool)
    .await
    .expect("observations listed")
}

/// `(available, reserved)` of `seller`'s digital test listing `listing_id`.
async fn stock(pool: &PgPool, seller: &TestActor, listing_id: &str) -> (i64, i64) {
    let (_, available, reserved, _) =
        listing_facts(pool, &format!("listing:{}_{listing_id}", seller.pubky)).await;
    (available, reserved)
}

/// `(payment state, order state)` as the buyer's and then the seller's order
/// projection shows them.
async fn projected_states(
    app: &TestApp,
    buyer: &TestActor,
    seller: &TestActor,
    order: &PendingOrder,
) -> Vec<(String, String)> {
    let mut seen = Vec::new();
    for actor in [buyer, seller] {
        let (status, body) = common::send(
            app.router.clone(),
            "GET",
            &format!("/v1/orders/{}", order.order_id),
            Some(&actor.token),
            &Value::Null,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        seen.push((
            body["payment"]["state"]
                .as_str()
                .expect("the order projection carries its payment")
                .to_string(),
            body["state"].as_str().expect("order state").to_string(),
        ));
    }
    seen
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_completed_task_echoing_the_minted_reference_and_prepared_terms_confirms(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let (order, reference) = registered_digital_locks_order_with_reference(
        &app,
        &seller,
        &buyer,
        "boots_01",
        TEST_BUNDLE_ID,
        0xA01,
    )
    .await;
    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Completed(Some(echoed_binding(&seller, &reference))),
    );

    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.locks_completions_applied, 1);
    let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(state, "confirmed");
    assert_eq!(order_state(&app.pool, &order.order_id).await, "paid");
    assert_eq!(confirmation_events(&app.pool).await, 1);
}

// Every way a completed task can carry terms other than the prepared ones
// leaves the payment unconfirmed: the correlation stops polling, records a
// static reason and nothing else, and the payment window expires the payment
// and returns the held unit on its own schedule.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_completed_task_that_does_not_carry_the_prepared_terms_never_confirms(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let other_creator = new_actor(&app).await;
    let buyer = new_actor(&app).await;

    type Mutate = Box<dyn Fn(&mut LocksClientBinding)>;
    let cheaper_lock = format!(
        "pubky{}",
        lock_resource_for_payment(&seller.pubky, 100, "USD")
    );
    let foreign_lock = format!("pubky{}", lock_resource_for(&other_creator.pubky));
    let cases: Vec<(&str, Option<Mutate>, &str)> = vec![
        (
            "a reference minted for another application",
            Some(Box::new(|b| {
                b.client_reference = "x9Kq_3-jW0sN8uYv1tB6rZpLmE4cA2dHfG7iOoQwXyU".to_string()
            })),
            "binding_mismatch",
        ),
        (
            "the reference with a character changed",
            Some(Box::new(|b| {
                let last = b.client_reference.pop().expect("reference is not empty");
                b.client_reference.push(if last == 'A' { 'B' } else { 'A' });
            })),
            "binding_mismatch",
        ),
        (
            "the reference with case folded",
            Some(Box::new(|b| {
                b.client_reference = b.client_reference.to_ascii_lowercase();
            })),
            "binding_mismatch",
        ),
        (
            "a cheaper lock of the same creator",
            Some(Box::new(move |b| {
                b.pubky_lock_resource = cheaper_lock.clone();
            })),
            "binding_mismatch",
        ),
        (
            "another creator's lock",
            Some(Box::new(move |b| {
                b.pubky_lock_resource = foreign_lock.clone();
            })),
            "binding_mismatch",
        ),
        (
            "a different criterion",
            Some(Box::new(|b| b.criterion_ids = vec!["other".to_string()])),
            "binding_mismatch",
        ),
        (
            "the criterion twice",
            Some(Box::new(|b| {
                b.criterion_ids = vec!["paykit".to_string(), "paykit".to_string()]
            })),
            "binding_mismatch",
        ),
        (
            "no criteria",
            Some(Box::new(|b| b.criterion_ids = vec![])),
            "binding_mismatch",
        ),
    ];

    let mut orders = Vec::new();
    for (index, (label, mutate, _)) in cases.iter().enumerate() {
        let digit = index as u32 + 2;
        let bundle = bundle_id_with(digit);
        let (order, reference) = registered_digital_locks_order_with_reference(
            &app,
            &seller,
            &buyer,
            &format!("boots_{digit:02}"),
            &bundle,
            0xA10 + u64::from(digit),
        )
        .await;
        let outcome = match mutate {
            Some(mutate) => {
                let mut binding = echoed_binding(&seller, &reference);
                mutate(&mut binding);
                LocksLookupOutcome::Completed(Some(binding))
            }
            None => LocksLookupOutcome::Completed(None),
        };
        fake.set_outcome(&bundle, outcome);
        orders.push((label, order));
    }

    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.locks_completions_applied, 0);
    for ((label, order), (_, _, expected)) in orders.iter().zip(&cases) {
        let (state, _, revision) = payment_state(&app.pool, &order.payment_id).await;
        assert_eq!(state, "awaiting_entitlement", "{label}: payment untouched");
        assert_eq!(revision, 3, "{label}: no revision after registration");
        assert_eq!(
            order_state(&app.pool, &order.order_id).await,
            "pending_payment",
            "{label}"
        );
        let (verification_state, observed) =
            correlation_outcome(&app.pool, &order.payment_id).await;
        assert_eq!(verification_state, "upstream_failed", "{label}");
        assert_eq!(observed.as_deref(), Some(*expected), "{label}");
        assert_eq!(
            binding_observations(&app.pool, &order.payment_id).await,
            vec![("completed".to_string(), expected.to_string())],
            "{label}: one static observation"
        );
    }
    assert_eq!(confirmation_events(&app.pool).await, 0);
    assert_eq!(count(&app.pool, "SELECT COUNT(*) FROM receipts").await, 0);

    // Refused tasks are terminal for polling: nothing is looked up again.
    let lookups = fake.lookup_count();
    assert_eq!(lookups, cases.len());
    app.clock.advance_seconds(60);
    run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(fake.lookup_count(), lookups);

    for (index, (label, _)) in orders.iter().enumerate() {
        let listing = format!("listing:{}_boots_{:02}", seller.pubky, index + 2);
        let (_, available, reserved, _) = listing_facts(&app.pool, &listing).await;
        assert_eq!((available, reserved), (0, 1), "{label}: the unit is held");
    }

    // The payment window expires every one of them on its own clock and
    // returns every held unit.
    app.clock.advance_seconds(3_600);
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.payment_windows_expired, cases.len() as u64);
    for (index, (label, order)) in orders.iter().enumerate() {
        let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
        assert_eq!(state, "expired", "{label}");
        assert_eq!(
            order_state(&app.pool, &order.order_id).await,
            "cancelled",
            "{label}"
        );
        let listing = format!("listing:{}_boots_{:02}", seller.pubky, index + 2);
        let (_, available, reserved, _) = listing_facts(&app.pool, &listing).await;
        assert_eq!((available, reserved), (1, 0), "{label}: the unit is back");
    }
}

// The attack the binding exists for, with the resource and criterion
// identical across both orders so that only the reference tells the payments
// apart: the buyer holds two orders for one lock and registers each order's
// bundle, but each bundle's task carries the OTHER order's reference (a task
// completed for one order replayed against the other). Two verification
// passes run at once over the batch together with a legitimately bound
// order and an unbound one. Exactly the legitimate order confirms, the
// unbound one is parked for review once; each refusal is recorded once; no
// row is looked up twice.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn concurrent_passes_confirm_only_the_order_whose_reference_the_task_carries(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let locks = app.state.locks.clone().expect("locks runtime");

    let bundles = [
        bundle_id_with(2),
        bundle_id_with(3),
        bundle_id_with(4),
        bundle_id_with(5),
    ];
    let mut orders = Vec::new();
    for (index, bundle) in bundles.iter().enumerate() {
        orders.push(
            registered_digital_locks_order_with_reference(
                &app,
                &seller,
                &buyer,
                &format!("boots_{:02}", index + 2),
                bundle,
                0xB01 + index as u64,
            )
            .await,
        );
    }
    let mut orders = orders.into_iter();
    let (first, first_ref) = orders.next().expect("first order");
    let (second, second_ref) = orders.next().expect("second order");
    let (legit, legit_ref) = orders.next().expect("legitimate order");
    let (unbound, _) = orders.next().expect("unbound order");
    fake.set_outcome(
        &bundles[0],
        LocksLookupOutcome::Completed(Some(echoed_binding(&seller, &second_ref))),
    );
    fake.set_outcome(
        &bundles[1],
        LocksLookupOutcome::Completed(Some(echoed_binding(&seller, &first_ref))),
    );
    fake.set_outcome(
        &bundles[2],
        LocksLookupOutcome::Completed(Some(echoed_binding(&seller, &legit_ref))),
    );
    fake.set_outcome(&bundles[3], LocksLookupOutcome::Completed(None));

    let now = app.clock.now();
    let (left, right) = tokio::join!(
        workers::verify_due_locks_lifecycles(&app.state, &locks, now),
        workers::verify_due_locks_lifecycles(&app.state, &locks, now),
    );
    assert_eq!(
        left.expect("first pass") + right.expect("second pass"),
        2,
        "the legitimately bound order confirms and the unbound one is parked"
    );
    let mut looked_up: Vec<String> = fake
        .lookups()
        .into_iter()
        .map(|(_, bundle)| bundle)
        .collect();
    looked_up.sort();
    let mut expected_lookups = bundles.to_vec();
    expected_lookups.sort();
    assert_eq!(
        looked_up, expected_lookups,
        "no correlation is claimed twice"
    );

    let (state, _, _) = payment_state(&app.pool, &legit.payment_id).await;
    assert_eq!(state, "confirmed");
    assert_eq!(order_state(&app.pool, &legit.order_id).await, "paid");
    assert_eq!(confirmation_events(&app.pool).await, 1);
    for (order, outcome, payment) in [
        (&first, "binding_mismatch", "awaiting_entitlement"),
        (&second, "binding_mismatch", "awaiting_entitlement"),
        (&unbound, "binding_missing", "manual_review"),
    ] {
        let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
        assert_eq!(state, payment, "{outcome}");
        assert_eq!(
            order_state(&app.pool, &order.order_id).await,
            "pending_payment"
        );
        assert_eq!(
            binding_observations(&app.pool, &order.payment_id).await,
            vec![("completed".to_string(), outcome.to_string())]
        );
    }
    assert_eq!(manual_review_events(&app.pool).await, 1);
}

// A Lock Server response in flight while the payment window lapses. The
// first pass claims the correlation and parks inside the lookup; the clock
// passes the window, a second pass re-claims the now-due row, the window
// sweep expires the payment and the parked response is released last. A task
// that carries another order's reference must neither pay the expired order
// (the late-money path) nor be recorded twice.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_foreign_task_arriving_after_the_window_never_reaches_late_money(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let (order, _reference) = registered_digital_locks_order_with_reference(
        &app,
        &seller,
        &buyer,
        "boots_01",
        TEST_BUNDLE_ID,
        0xC01,
    )
    .await;
    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Completed(Some(echoed_binding(
            &seller,
            "x9Kq_3-jW0sN8uYv1tB6rZpLmE4cA2dHfG7iOoQwXyU",
        ))),
    );

    let release = fake.park_next_lookup();
    let in_flight = tokio::spawn({
        let state = app.state.clone();
        let locks = state.locks.clone().expect("locks runtime");
        let now = app.clock.now();
        async move { workers::verify_due_locks_lifecycles(&state, &locks, now).await }
    });
    while fake.lookup_count() < 1 {
        tokio::task::yield_now().await;
    }

    app.clock.advance_seconds(3_601);
    let now = app.clock.now();
    let locks = app.state.locks.clone().expect("locks runtime");
    let second = workers::verify_due_locks_lifecycles(&app.state, &locks, now)
        .await
        .expect("second pass");
    assert_eq!(second, 0);
    let expired = workers::expire_due_payment_windows(&app.state, now)
        .await
        .expect("window sweep");
    assert_eq!(expired, 1);
    release.notify_one();
    let first = in_flight.await.expect("pass joins").expect("first pass");
    assert_eq!(first, 0);

    assert_eq!(fake.lookup_count(), 2);
    let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(state, "expired", "the foreign task never moved the payment");
    assert_eq!(order_state(&app.pool, &order.order_id).await, "cancelled");
    assert_eq!(confirmation_events(&app.pool).await, 0);
    assert_eq!(
        count(
            &app.pool,
            "SELECT COUNT(*) FROM events WHERE kind = 'payment.manual_review'"
        )
        .await,
        0
    );
    assert_eq!(
        binding_observations(&app.pool, &order.payment_id).await,
        vec![("completed".to_string(), "binding_mismatch".to_string())],
        "the refusal raced by two passes is recorded once"
    );
    let (verification_state, _) = correlation_outcome(&app.pool, &order.payment_id).await;
    assert_eq!(verification_state, "upstream_failed");
}

// The same interleaving with the task that does carry the prepared terms:
// the second pass pays the order through the late path and the parked first
// response, released afterwards, is a harmless duplicate. This is what makes
// the previous test's refusal evidence of the binding rather than of the gate.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_bound_task_arriving_after_the_window_pays_once_even_when_two_passes_raced(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let (order, reference) = registered_digital_locks_order_with_reference(
        &app,
        &seller,
        &buyer,
        "boots_01",
        TEST_BUNDLE_ID,
        0xC11,
    )
    .await;
    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Completed(Some(echoed_binding(&seller, &reference))),
    );

    let release = fake.park_next_lookup();
    let in_flight = tokio::spawn({
        let state = app.state.clone();
        let locks = state.locks.clone().expect("locks runtime");
        let now = app.clock.now();
        async move { workers::verify_due_locks_lifecycles(&state, &locks, now).await }
    });
    while fake.lookup_count() < 1 {
        tokio::task::yield_now().await;
    }

    app.clock.advance_seconds(3_601);
    let now = app.clock.now();
    let locks = app.state.locks.clone().expect("locks runtime");
    workers::expire_due_payment_windows(&app.state, now)
        .await
        .expect("window sweep");
    let second = workers::verify_due_locks_lifecycles(&app.state, &locks, now)
        .await
        .expect("second pass");
    assert_eq!(second, 1);
    release.notify_one();
    let first = in_flight.await.expect("pass joins").expect("first pass");
    assert_eq!(first, 0, "the released duplicate has no further effect");

    let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(state, "confirmed");
    assert_eq!(order_state(&app.pool, &order.order_id).await, "paid");
    assert_eq!(confirmation_events(&app.pool).await, 1);
    assert!(binding_observations(&app.pool, &order.payment_id)
        .await
        .is_empty());
}

// A correlation that predates preparation has no sealed facts to compare a
// task against, so no completion can qualify it; the payment is parked for
// review rather than dropped.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_correlation_without_sealed_binding_facts_never_confirms(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let (order, reference) = registered_digital_locks_order_with_reference(
        &app,
        &seller,
        &buyer,
        "boots_01",
        TEST_BUNDLE_ID,
        0xD01,
    )
    .await;
    sqlx::query(
        "UPDATE payment_locks_correlations SET client_reference_ciphertext = NULL, \
         expected_resource_ciphertext = NULL, criterion_id = NULL WHERE payment_id = $1::uuid",
    )
    .bind(&order.payment_id)
    .execute(&app.pool)
    .await
    .expect("model a pre-preparation correlation");
    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Completed(Some(echoed_binding(&seller, &reference))),
    );

    let summary = run_once(&app.state, Uuid::new_v4(), app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(
        summary.locks_completions_applied, 1,
        "parked, not confirmed"
    );
    let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(state, "manual_review");
    assert_eq!(confirmation_events(&app.pool).await, 0);
    assert_eq!(count(&app.pool, "SELECT COUNT(*) FROM receipts").await, 0);
    assert_eq!(
        binding_observations(&app.pool, &order.payment_id).await,
        vec![("completed".to_string(), "binding_unverifiable".to_string())]
    );
}

// A pass that read a non-terminal status keeps working while another pass
// refuses the same correlation. Its late write must not turn the refused
// correlation back into a pending observation or add a history row: the
// refusal is the terminal record.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_late_pending_observation_never_overwrites_a_binding_refusal(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let (order, _reference) = registered_digital_locks_order_with_reference(
        &app,
        &seller,
        &buyer,
        "boots_01",
        TEST_BUNDLE_ID,
        0xE01,
    )
    .await;
    let locks = app.state.locks.clone().expect("locks runtime");

    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Status(LocksTaskStatus::Pending),
    );
    let release = fake.park_next_lookup();
    let in_flight = tokio::spawn({
        let state = app.state.clone();
        let locks = locks.clone();
        let now = app.clock.now();
        async move { workers::verify_due_locks_lifecycles(&state, &locks, now).await }
    });
    while fake.lookup_count() < 1 {
        tokio::task::yield_now().await;
    }

    fake.set_outcome(TEST_BUNDLE_ID, LocksLookupOutcome::Completed(None));
    app.clock.advance_seconds(60);
    let second = workers::verify_due_locks_lifecycles(&app.state, &locks, app.clock.now())
        .await
        .expect("second pass");
    assert_eq!(second, 1, "the unbound completion parks the payment");
    assert_eq!(
        binding_observations(&app.pool, &order.payment_id).await,
        vec![("completed".to_string(), "binding_missing".to_string())]
    );

    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Status(LocksTaskStatus::Pending),
    );
    release.notify_one();
    in_flight
        .await
        .expect("pass joins")
        .expect("first pass completes");

    let (verification_state, observed) = correlation_outcome(&app.pool, &order.payment_id).await;
    assert_eq!(verification_state, "upstream_failed");
    assert_eq!(observed.as_deref(), Some("binding_missing"));
    assert_eq!(
        payment_state(&app.pool, &order.payment_id).await.0,
        "manual_review"
    );
    let history: Vec<(String, String)> = sqlx::query_as(
        "SELECT o.observed_status, o.outcome FROM payment_locks_observations o \
         JOIN payment_locks_correlations c ON c.id = o.correlation_id \
         WHERE c.payment_id = $1::uuid ORDER BY o.id",
    )
    .bind(&order.payment_id)
    .fetch_all(&app.pool)
    .await
    .expect("observations listed");
    assert_eq!(
        history,
        vec![("completed".to_string(), "binding_missing".to_string())],
        "the late pending observation left no row"
    );
}

// ---------------------------------------------------------------------------
// Completed tasks that cannot be verified against the prepared payment: the
// payment is parked in `manual_review` with the fact retained, never
// confirmed, and its held unit still returns with the payment window.
// ---------------------------------------------------------------------------

// A buyer who paid through a client that predates the reference submits the
// bundle without it. The completion confirms nothing, but it is not dropped:
// the payment waits in review, both parties see that, and the unit returns
// at the end of the window like any unpaid hold. A later pass never looks the
// task up again and no manual-review watcher moves the payment.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_completion_without_a_binding_is_parked_and_its_unit_returns_with_the_window(
    pool: PgPool,
) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order =
        registered_digital_locks_order(&app, &seller, &buyer, "boots_01", TEST_BUNDLE_ID, 0xF01)
            .await;
    fake.set_outcome(TEST_BUNDLE_ID, LocksLookupOutcome::Completed(None));
    assert_eq!(stock(&app.pool, &seller, "boots_01").await, (0, 1));

    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.locks_completions_applied, 1, "parked");
    let (state, _, revision) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(state, "manual_review");
    assert_eq!(revision, 4, "one revision for the parking");
    assert_eq!(
        correlation_outcome(&app.pool, &order.payment_id).await,
        (
            "upstream_failed".to_string(),
            Some("binding_missing".to_string())
        )
    );
    assert_eq!(
        observation_history(&app.pool, &order.payment_id).await,
        vec![("completed".to_string(), "binding_missing".to_string())]
    );
    assert_eq!(manual_review_events(&app.pool).await, 1);
    assert_eq!(confirmation_events(&app.pool).await, 0);
    assert_eq!(count(&app.pool, "SELECT COUNT(*) FROM receipts").await, 0);
    assert_eq!(stock(&app.pool, &seller, "boots_01").await, (0, 1));
    assert_eq!(
        projected_states(&app, &buyer, &seller, &order).await,
        vec![
            ("manual_review".to_string(), "pending_payment".to_string()),
            ("manual_review".to_string(), "pending_payment".to_string()),
        ]
    );

    app.clock.advance_seconds(60);
    run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(
        fake.lookup_count(),
        1,
        "the parked task is not polled again"
    );
    assert_eq!(manual_review_events(&app.pool).await, 1);

    app.clock.advance_seconds(3_600);
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.payment_windows_expired, 1);
    assert_eq!(order_state(&app.pool, &order.order_id).await, "cancelled");
    assert_eq!(stock(&app.pool, &seller, "boots_01").await, (1, 0));
    assert_eq!(
        projected_states(&app, &buyer, &seller, &order).await,
        vec![
            ("manual_review".to_string(), "cancelled".to_string()),
            ("manual_review".to_string(), "cancelled".to_string()),
        ]
    );

    // Past the two-business-day SLA and the seven-day inactivity reaper: the
    // Paykit-only watchers leave a parked Locks payment where it is.
    app.clock.advance_seconds(8 * 86_400);
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.manual_review_sla_alerts, 0);
    let (state, _, _) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(state, "manual_review");
    let resolution: Option<String> =
        sqlx::query_scalar("SELECT resolution_outcome FROM payments WHERE id = $1::uuid")
            .bind(&order.payment_id)
            .fetch_one(&app.pool)
            .await
            .expect("payment row");
    assert_eq!(resolution, None);
    assert_eq!(manual_review_events(&app.pool).await, 1);
    assert_eq!(confirmation_events(&app.pool).await, 0);
    assert_eq!(count(&app.pool, "SELECT COUNT(*) FROM receipts").await, 0);
}

/// A completion without a binding whose Lock Server response is in flight
/// while the payment window lapses: the first pass parks inside the lookup, a
/// second pass re-claims the due row, and the window sweep runs before
/// (`sweep_first`) or after the second pass. The parked response is released
/// last. Either way the payment is parked exactly once, the order is
/// cancelled, the unit returns and nothing confirms. An earlier lookup found
/// no task, so the window sweep does not wait on it as a live one.
async fn race_an_unbound_completion_against_the_window(pool: PgPool, sweep_first: bool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order =
        registered_digital_locks_order(&app, &seller, &buyer, "boots_01", TEST_BUNDLE_ID, 0xF11)
            .await;
    let locks = app.state.locks.clone().expect("locks runtime");
    fake.set_outcome(TEST_BUNDLE_ID, LocksLookupOutcome::NotFound);
    workers::verify_due_locks_lifecycles(&app.state, &locks, app.clock.now())
        .await
        .expect("first lookup");
    fake.set_outcome(TEST_BUNDLE_ID, LocksLookupOutcome::Completed(None));
    app.clock.advance_seconds(61);

    let release = fake.park_next_lookup();
    let in_flight = tokio::spawn({
        let state = app.state.clone();
        let locks = locks.clone();
        let now = app.clock.now();
        async move { workers::verify_due_locks_lifecycles(&state, &locks, now).await }
    });
    while fake.lookup_count() < 2 {
        tokio::task::yield_now().await;
    }

    app.clock.advance_seconds(3_601 - 61);
    let now = app.clock.now();
    let (second, expired) = if sweep_first {
        let expired = workers::expire_due_payment_windows(&app.state, now)
            .await
            .expect("window sweep");
        assert_eq!(
            payment_state(&app.pool, &order.payment_id).await.0,
            "expired"
        );
        let second = workers::verify_due_locks_lifecycles(&app.state, &locks, now)
            .await
            .expect("second pass");
        (second, expired)
    } else {
        let second = workers::verify_due_locks_lifecycles(&app.state, &locks, now)
            .await
            .expect("second pass");
        let expired = workers::expire_due_payment_windows(&app.state, now)
            .await
            .expect("window sweep");
        (second, expired)
    };
    assert_eq!(second, 1, "the second pass parks the payment");
    assert_eq!(expired, 1, "the window cancels the order either way");
    release.notify_one();
    let first = in_flight.await.expect("pass joins").expect("first pass");
    assert_eq!(first, 0, "the released duplicate has no effect");

    assert_eq!(fake.lookup_count(), 3);
    let (state, _, revision) = payment_state(&app.pool, &order.payment_id).await;
    assert_eq!(state, "manual_review");
    assert_eq!(
        revision,
        if sweep_first { 5 } else { 4 },
        "expired then parked, or parked only"
    );
    assert_eq!(order_state(&app.pool, &order.order_id).await, "cancelled");
    assert_eq!(stock(&app.pool, &seller, "boots_01").await, (1, 0));
    assert_eq!(manual_review_events(&app.pool).await, 1);
    assert_eq!(confirmation_events(&app.pool).await, 0);
    assert_eq!(count(&app.pool, "SELECT COUNT(*) FROM receipts").await, 0);
    assert_eq!(
        binding_observations(&app.pool, &order.payment_id).await,
        vec![("completed".to_string(), "binding_missing".to_string())],
        "the parking raced by two passes is recorded once"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_late_unbound_completion_parks_the_expired_payment_once(pool: PgPool) {
    race_an_unbound_completion_against_the_window(pool, true).await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn an_unbound_completion_parked_before_the_sweep_still_returns_the_unit_once(pool: PgPool) {
    race_an_unbound_completion_against_the_window(pool, false).await;
}

/// Advances the test clock by one poll interval and runs a worker pass.
async fn next_poll(app: &TestApp, holder: Uuid) -> workers::WorkerSummary {
    app.clock.advance_seconds(61);
    run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs")
}

// A completed task whose `client_binding` is not the documented shape is
// retried, because a Lock Server fault could be repaired, but not forever: a
// write-once task never changes its binding. The first sighting is recorded
// once; one day later the payment is parked, after the window has already
// expired it and returned the unit.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_malformed_binding_is_retried_for_a_bounded_time_then_parked(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order =
        registered_digital_locks_order(&app, &seller, &buyer, "boots_01", TEST_BUNDLE_ID, 0xF21)
            .await;
    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::CompletedMalformedBinding,
    );
    let first_seen = app.clock.now();

    let summary = run_once(&app.state, holder, first_seen)
        .await
        .expect("worker pass runs");
    assert_eq!(summary.locks_completions_applied, 0);
    assert_eq!(
        correlation_outcome(&app.pool, &order.payment_id).await,
        (
            "pending".to_string(),
            Some("retry_binding_malformed".to_string())
        )
    );
    next_poll(&app, holder).await;
    assert_eq!(fake.lookup_count(), 2, "still retried");
    assert_eq!(
        observation_history(&app.pool, &order.payment_id).await,
        vec![(
            "completed".to_string(),
            "retry_binding_malformed".to_string()
        )],
        "the first sighting is recorded once"
    );
    assert_eq!(
        payment_state(&app.pool, &order.payment_id).await.0,
        "awaiting_entitlement"
    );

    // One second short of the bound: the window has expired the payment and
    // returned the unit, and the task is still retried.
    let short = workers::LOCKS_UNVERIFIED_RETRY_SECONDS - 1;
    app.clock
        .advance_seconds(short - (app.clock.now() - first_seen).num_seconds());
    run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(fake.lookup_count(), 3);
    assert_eq!(
        correlation_outcome(&app.pool, &order.payment_id).await.0,
        "pending"
    );
    assert_eq!(
        payment_state(&app.pool, &order.payment_id).await.0,
        "expired"
    );
    assert_eq!(order_state(&app.pool, &order.order_id).await, "cancelled");
    assert_eq!(stock(&app.pool, &seller, "boots_01").await, (1, 0));

    let summary = next_poll(&app, holder).await;
    assert_eq!(summary.locks_completions_applied, 1, "parked at the bound");
    assert_eq!(
        payment_state(&app.pool, &order.payment_id).await.0,
        "manual_review"
    );
    assert_eq!(
        correlation_outcome(&app.pool, &order.payment_id).await,
        (
            "upstream_failed".to_string(),
            Some("binding_malformed".to_string())
        )
    );
    assert_eq!(
        binding_observations(&app.pool, &order.payment_id).await,
        vec![("completed".to_string(), "binding_malformed".to_string())]
    );
    assert_eq!(manual_review_events(&app.pool).await, 1);
    assert_eq!(confirmation_events(&app.pool).await, 0);

    next_poll(&app, holder).await;
    assert_eq!(fake.lookup_count(), 4, "polling stopped at the bound");
}

// Sealed facts that do not open under the configured key (a key rotation, a
// corrupted row) fail the item and are retried, so an operator can restore
// the key, but only for a bounded time: then the payment is parked with its
// own label. The task in this test does carry the prepared terms; it never
// confirms because nothing can be compared with it.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn sealed_binding_facts_that_cannot_be_opened_are_retried_then_parked(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let (order, reference) = registered_digital_locks_order_with_reference(
        &app,
        &seller,
        &buyer,
        "boots_01",
        TEST_BUNDLE_ID,
        0xF31,
    )
    .await;
    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Completed(Some(echoed_binding(&seller, &reference))),
    );
    sqlx::query(
        "UPDATE payment_locks_correlations \
         SET client_reference_ciphertext = set_byte(client_reference_ciphertext, 30, \
             get_byte(client_reference_ciphertext, 30) # 1) \
         WHERE payment_id = $1::uuid",
    )
    .bind(&order.payment_id)
    .execute(&app.pool)
    .await
    .expect("corrupt the sealed reference");
    let first_seen = app.clock.now();

    let summary = run_once(&app.state, holder, first_seen)
        .await
        .expect("the failed item does not fail the pass");
    assert_eq!(summary.locks_completions_applied, 0);
    next_poll(&app, holder).await;
    assert_eq!(fake.lookup_count(), 2, "still retried");
    assert_eq!(
        observation_history(&app.pool, &order.payment_id).await,
        vec![(
            "completed".to_string(),
            "retry_binding_unopenable".to_string()
        )]
    );
    assert_eq!(
        correlation_outcome(&app.pool, &order.payment_id).await.0,
        "pending"
    );

    let short = workers::LOCKS_UNVERIFIED_RETRY_SECONDS - 1;
    app.clock
        .advance_seconds(short - (app.clock.now() - first_seen).num_seconds());
    run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(
        correlation_outcome(&app.pool, &order.payment_id).await.0,
        "pending"
    );

    let summary = next_poll(&app, holder).await;
    assert_eq!(summary.locks_completions_applied, 1, "parked at the bound");
    assert_eq!(
        payment_state(&app.pool, &order.payment_id).await.0,
        "manual_review"
    );
    assert_eq!(
        binding_observations(&app.pool, &order.payment_id).await,
        vec![("completed".to_string(), "binding_unopenable".to_string())]
    );
    assert_eq!(confirmation_events(&app.pool).await, 0);
    assert_eq!(count(&app.pool, "SELECT COUNT(*) FROM receipts").await, 0);
    assert_eq!(stock(&app.pool, &seller, "boots_01").await, (1, 0));
}

// Two passes that both looked up a malformed binding (the second re-claimed
// the row after the poll interval) answer while the test holds the
// correlation row. Only the newer claim records the first sighting, so the
// retry bound has one starting point.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn concurrent_passes_record_the_first_sighting_of_a_malformed_binding_once(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order =
        registered_digital_locks_order(&app, &seller, &buyer, "boots_01", TEST_BUNDLE_ID, 0xF31)
            .await;
    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::CompletedMalformedBinding,
    );
    let (first, second) =
        two_passes_meeting_on_the_held_correlation(&app, &fake, &order.payment_id).await;
    assert_eq!((first, second), (0, 0), "nothing is applied while retrying");
    assert_eq!(
        observation_history(&app.pool, &order.payment_id).await,
        vec![(
            "completed".to_string(),
            "retry_binding_malformed".to_string()
        )],
        "the first sighting is recorded once"
    );
    assert_eq!(
        correlation_outcome(&app.pool, &order.payment_id).await,
        (
            "pending".to_string(),
            Some("retry_binding_malformed".to_string())
        )
    );
    assert_eq!(
        payment_state(&app.pool, &order.payment_id).await.0,
        "awaiting_entitlement"
    );
}

/// Runs two worker passes over the same correlation (the second re-claims it
/// after the poll interval while the first one's lookup is in flight) and
/// releases both answers while the test holds the correlation row. The first
/// pass's claim is stale, so its write matches no row and it finishes
/// without waiting on the held lock; the second waits until the test
/// releases the row. Returns what each pass applied.
async fn two_passes_meeting_on_the_held_correlation(
    app: &TestApp,
    fake: &FakeLocksClient,
    payment_id: &str,
) -> (u64, u64) {
    let locks = app.state.locks.clone().expect("locks runtime");
    let spawn_pass = |now| {
        let state = app.state.clone();
        let locks = locks.clone();
        tokio::spawn(async move { workers::verify_due_locks_lifecycles(&state, &locks, now).await })
    };

    let release_first = fake.park_next_lookup();
    let first = spawn_pass(app.clock.now());
    while fake.lookup_count() < 1 {
        tokio::task::yield_now().await;
    }
    app.clock.advance_seconds(61);
    let release_second = fake.park_next_lookup();
    let second = spawn_pass(app.clock.now());
    while fake.lookup_count() < 2 {
        tokio::task::yield_now().await;
    }

    let mut holder = app.pool.begin().await.expect("holder transaction");
    sqlx::query("SELECT id FROM payment_locks_correlations WHERE payment_id = $1::uuid FOR UPDATE")
        .bind(payment_id)
        .execute(&mut *holder)
        .await
        .expect("correlation row held");
    release_first.notify_one();
    release_second.notify_one();
    while !first.is_finished()
        || count(
            &app.pool,
            "SELECT COUNT(*) FROM pg_stat_activity \
             WHERE datname = current_database() AND wait_event_type = 'Lock'",
        )
        .await
            < 1
    {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    holder.commit().await.expect("correlation row released");

    let first = first.await.expect("first pass joins").expect("first pass");
    let second = second
        .await
        .expect("second pass joins")
        .expect("second pass");
    (first, second)
}

// Two passes that both saw the task `in_progress` record that status once:
// only the newer claim writes it, and only if the stored status still
// differs.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn concurrent_passes_record_a_nonterminal_status_once(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order =
        registered_digital_locks_order(&app, &seller, &buyer, "boots_01", TEST_BUNDLE_ID, 0xF41)
            .await;
    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Status(LocksTaskStatus::InProgress),
    );

    let (first, second) =
        two_passes_meeting_on_the_held_correlation(&app, &fake, &order.payment_id).await;
    assert_eq!((first, second), (0, 0));
    let in_progress = observation_history(&app.pool, &order.payment_id)
        .await
        .into_iter()
        .filter(|(status, _)| status == "in_progress")
        .count();
    assert_eq!(in_progress, 1, "the status is recorded once");
    assert_eq!(
        correlation_outcome(&app.pool, &order.payment_id).await,
        ("pending".to_string(), Some("in_progress".to_string()))
    );
}

async fn wait_for_locks_db_waiter(pool: &PgPool) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let waiting: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pg_stat_activity \
             WHERE datname = current_database() \
               AND pid <> pg_backend_pid() \
               AND state = 'active' \
               AND wait_event_type = 'Lock'",
        )
        .fetch_one(pool)
        .await
        .expect("query pg_stat_activity for locks waiter");
        if waiting > 0 {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for Locks command to block on PostgreSQL row lock"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn locks_register_and_prepare_replay_blocked_on_payment_lock_across_expiry_fail_closed(
    pool: PgPool,
) {
    let (app, _fake) = test_app_with_locks(pool.clone()).await;
    let seller_a = new_actor(&app).await;
    let buyer_a = new_actor(&app).await;
    let seller_b = new_actor(&app).await;
    let buyer_b = new_actor(&app).await;

    // 1. `payment.register_locks`: block on `payments ... FOR UPDATE` while the
    //    clock crosses `window_expires_at + REGISTRATION_GRACE_SECONDS`, then
    //    unlock and assert the command fails closed without transitioning
    //    `preparation_state` to `registered`.
    let order_a = create_pending_locks_order(&app, &seller_a, &buyer_a).await;
    let (status, prep_a) = execute(
        &app,
        &buyer_a.token,
        &common::prepare_locks_command(&order_a.payment_id, 150),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "prepare A: {prep_a}");
    let window_a: chrono::DateTime<chrono::Utc> = sqlx::query_scalar(
        "SELECT window_expires_at FROM payment_locks_correlations WHERE payment_id = $1::uuid",
    )
    .bind(&order_a.payment_id)
    .fetch_one(&pool)
    .await
    .expect("window_expires_at A");

    let mut blocker_a = pool.begin().await.expect("blocker tx A");
    let _: Uuid = sqlx::query_scalar("SELECT id FROM payments WHERE id = $1::uuid FOR UPDATE")
        .bind(&order_a.payment_id)
        .fetch_one(&mut *blocker_a)
        .await
        .expect("lock payment A");

    let router_a = app.router.clone();
    let token_a = buyer_a.token.clone();
    let reg_cmd = register_locks_command(
        &order_a.payment_id,
        2,
        TEST_BUNDLE_ID,
        &lock_resource_for(&seller_a.pubky),
        151,
    );
    let reg_task = tokio::spawn(async move {
        send(router_a, "POST", "/v1/commands", Some(&token_a), &reg_cmd).await
    });

    wait_for_locks_db_waiter(&pool).await;
    let grace_end_a = window_a
        + chrono::Duration::seconds(marketplace_service::locks::REGISTRATION_GRACE_SECONDS);
    let delta_a = (grace_end_a - app.clock.now()).num_seconds() + 1;
    app.clock.advance_seconds(delta_a);
    blocker_a.rollback().await.expect("release payment lock A");

    let (status, body) = reg_task.await.expect("register task");
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "register crossing registration grace during lock wait must refuse: {body}"
    );
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("expired"),
        "expected expired refusal: {body}"
    );
    let (prep_state, bundle_is_null): (String, bool) = sqlx::query_as(
        "SELECT preparation_state, bundle_id_ciphertext IS NULL \
         FROM payment_locks_correlations WHERE payment_id = $1::uuid",
    )
    .bind(&order_a.payment_id)
    .fetch_one(&pool)
    .await
    .expect("correlation A state");
    assert_eq!(
        prep_state, "prepared",
        "expired registration must not mark correlation registered"
    );
    assert!(bundle_is_null, "must not persist bundle ciphertext");
    assert_eq!(payment_state(&pool, &order_a.payment_id).await.2, 2);

    // 2. `payment.prepare_locks` replay: block on `payments ... FOR UPDATE`
    //    while the clock crosses `window_expires_at + REGISTRATION_GRACE_SECONDS`,
    //    then unlock and assert the replay fails closed without returning the
    //    expired reference.
    let order_b = create_pending_locks_order(&app, &seller_b, &buyer_b).await;
    let (status, prep_b) = execute(
        &app,
        &buyer_b.token,
        &common::prepare_locks_command(&order_b.payment_id, 152),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "prepare B: {prep_b}");
    let leaked_reference = prep_b["result"]["client_reference"]
        .as_str()
        .expect("client reference B")
        .to_string();
    let window_b: chrono::DateTime<chrono::Utc> = sqlx::query_scalar(
        "SELECT window_expires_at FROM payment_locks_correlations WHERE payment_id = $1::uuid",
    )
    .bind(&order_b.payment_id)
    .fetch_one(&pool)
    .await
    .expect("window_expires_at B");

    let mut blocker_b = pool.begin().await.expect("blocker tx B");
    let _: Uuid = sqlx::query_scalar("SELECT id FROM payments WHERE id = $1::uuid FOR UPDATE")
        .bind(&order_b.payment_id)
        .fetch_one(&mut *blocker_b)
        .await
        .expect("lock payment B");

    let router_b = app.router.clone();
    let token_b = buyer_b.token.clone();
    let replay_cmd = common::prepare_locks_command(&order_b.payment_id, 153);
    let replay_task = tokio::spawn(async move {
        send(
            router_b,
            "POST",
            "/v1/commands",
            Some(&token_b),
            &replay_cmd,
        )
        .await
    });

    wait_for_locks_db_waiter(&pool).await;
    let grace_end_b = window_b
        + chrono::Duration::seconds(marketplace_service::locks::REGISTRATION_GRACE_SECONDS);
    let delta_b = (grace_end_b - app.clock.now()).num_seconds() + 1;
    app.clock.advance_seconds(delta_b);
    blocker_b.rollback().await.expect("release payment lock B");

    let (status, body) = replay_task.await.expect("prepare replay task");
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "prepare replay crossing registration grace during lock wait must refuse: {body}"
    );
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("expired"),
        "expected expired refusal: {body}"
    );
    assert!(
        !body.to_string().contains(&leaked_reference),
        "refused replay must not return expired client_reference: {body}"
    );

    // 3. `payment.prepare_locks` replay blocked specifically on the second row
    //    lock (`payment_locks_correlations ... FOR UPDATE`) after `payments`
    //    has already been acquired, proving `clock.now()` runs after BOTH row
    //    locks.
    let seller_c = new_actor(&app).await;
    let buyer_c = new_actor(&app).await;
    let order_c = create_pending_locks_order(&app, &seller_c, &buyer_c).await;
    let (status, prep_c) = execute(
        &app,
        &buyer_c.token,
        &common::prepare_locks_command(&order_c.payment_id, 154),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "prepare C: {prep_c}");
    let leaked_reference_c = prep_c["result"]["client_reference"]
        .as_str()
        .expect("client reference C")
        .to_string();
    let window_c: chrono::DateTime<chrono::Utc> = sqlx::query_scalar(
        "SELECT window_expires_at FROM payment_locks_correlations WHERE payment_id = $1::uuid",
    )
    .bind(&order_c.payment_id)
    .fetch_one(&pool)
    .await
    .expect("window_expires_at C");

    let mut blocker_c = pool.begin().await.expect("blocker tx C");
    let _: Uuid = sqlx::query_scalar(
        "SELECT id FROM payment_locks_correlations WHERE payment_id = $1::uuid FOR UPDATE",
    )
    .bind(&order_c.payment_id)
    .fetch_one(&mut *blocker_c)
    .await
    .expect("lock correlation C");

    let router_c = app.router.clone();
    let token_c = buyer_c.token.clone();
    let replay_cmd_c = common::prepare_locks_command(&order_c.payment_id, 155);
    let replay_task_c = tokio::spawn(async move {
        send(
            router_c,
            "POST",
            "/v1/commands",
            Some(&token_c),
            &replay_cmd_c,
        )
        .await
    });

    wait_for_locks_db_waiter(&pool).await;
    let grace_end_c = window_c
        + chrono::Duration::seconds(marketplace_service::locks::REGISTRATION_GRACE_SECONDS);
    let delta_c = (grace_end_c - app.clock.now()).num_seconds() + 1;
    app.clock.advance_seconds(delta_c);
    blocker_c
        .rollback()
        .await
        .expect("release correlation lock C");

    let (status, body) = replay_task_c.await.expect("prepare replay task C");
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "prepare replay crossing registration grace during correlation lock wait must refuse: {body}"
    );
    assert_eq!(body["error"]["code"], json!("INVALID_STATE"));
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("expired"),
        "expected expired refusal: {body}"
    );
    assert!(
        !body.to_string().contains(&leaked_reference_c),
        "refused replay must not return expired client_reference: {body}"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn locks_late_completion_annual_cap_refusal_propagates_post_advisory_lock_timestamp(
    pool: PgPool,
) {
    struct ShopLocksHomeserver {
        inner: Arc<dyn HomeserverListingClient>,
        seller_pubky: String,
        shop: Value,
    }

    impl HomeserverListingClient for ShopLocksHomeserver {
        fn fetch_listing<'a>(
            &'a self,
            seller_pubky: &'a str,
            listing_id: &'a str,
        ) -> Pin<Box<dyn Future<Output = HomeserverFetchOutcome> + Send + 'a>> {
            self.inner.fetch_listing(seller_pubky, listing_id)
        }

        fn fetch_drop<'a>(
            &'a self,
            seller_pubky: &'a str,
            drop_id: &'a str,
        ) -> Pin<Box<dyn Future<Output = HomeserverFetchOutcome> + Send + 'a>> {
            self.inner.fetch_drop(seller_pubky, drop_id)
        }

        fn fetch_content_lock<'a>(
            &'a self,
            creator_pubky: &'a str,
            content_path: &'a str,
        ) -> Pin<Box<dyn Future<Output = HomeserverFetchOutcome> + Send + 'a>> {
            self.inner.fetch_content_lock(creator_pubky, content_path)
        }

        fn fetch_shop<'a>(
            &'a self,
            seller_pubky: &'a str,
        ) -> Pin<Box<dyn Future<Output = HomeserverFetchOutcome> + Send + 'a>> {
            let outcome = if seller_pubky == self.seller_pubky {
                HomeserverFetchOutcome::Found(self.shop.clone())
            } else {
                HomeserverFetchOutcome::NotFound
            };
            Box::pin(async move { outcome })
        }
    }

    let (mut app, fake) = test_app_with_locks(pool.clone()).await;
    let seller = new_actor(&app).await;
    let inner_hs = app
        .state
        .homeserver
        .clone()
        .expect("locks fixture installs homeserver");
    let shop = json!({
        "schemaVersion": 1,
        "recordType": "shop",
        "ownerPubky": seller.pubky,
        "name": "Locks Cap Shop",
        "sellerStatus": "private",
        "location": { "countryCode": "DE" },
    });
    app = common::reconfigured(&app, |cfg| {
        cfg.eu_fence_enabled = true;
    });
    app.state = app
        .state
        .clone()
        .with_homeserver(Some(Arc::new(ShopLocksHomeserver {
            inner: inner_hs,
            seller_pubky: seller.pubky.clone(),
            shop,
        })));
    app.router = build_router(app.state.clone());
    let locks = app.state.locks.clone().expect("locks runtime");

    let seed_eur = |now: chrono::DateTime<chrono::Utc>| {
        let pool = pool.clone();
        async move {
            for (currency, rate) in [("EUR", "90000"), ("USD", "100000")] {
                for back in 0..3_i64 {
                    let accepted = now - chrono::Duration::seconds(60 * back);
                    let bucket_ts = accepted.timestamp() - accepted.timestamp().rem_euclid(60);
                    let bucket = chrono::DateTime::from_timestamp(bucket_ts, 0).expect("bucket");
                    sqlx::query(
                        "INSERT INTO fx_rate_samples \
                         (currency, rate, fetched_at, accepted_at, sample_bucket, source) \
                         VALUES ($1, $2::numeric, $3, $3, $4, 'blocktank') \
                         ON CONFLICT DO NOTHING",
                    )
                    .bind(currency)
                    .bind(rate)
                    .bind(accepted)
                    .bind(bucket)
                    .execute(&pool)
                    .await
                    .expect("seed fx sample");
                }
            }
        }
    };
    seed_eur(app.clock.now()).await;

    // Register a Locks-enabled listing with plenty of stock for 29 cap-filling
    // sales plus the 30th expired Locks order.
    let mut reg = register_command(&seller.pubky, 100);
    reg["payload"]["digital_lock"] = json!({
        "policyUri": lock_resource_for(&seller.pubky),
        "criterionId": "paykit",
    });
    as_digital_locks_listing(&mut reg);
    let (status, body) = execute(&app, &seller.token, &reg).await;
    assert_eq!(status, StatusCode::OK, "register: {body}");
    let listing_agg = format!("listing:{}_boots_01", seller.pubky);

    // Place and pay 15 sandbox sales (~1,850 EUR), then place orders 16 and 17
    // while room remains under the 2,000 EUR annual amount limit.
    for number in 1..=15_u64 {
        let buyer = new_actor(&app).await;
        let rev: i64 =
            sqlx::query_scalar("SELECT server_revision FROM listings WHERE aggregate_id = $1")
                .bind(&listing_agg)
                .fetch_one(&pool)
                .await
                .expect("rev");
        let mut checkout = as_digital_checkout(checkout_command_with_id(
            &seller.pubky,
            &common::indexed_command_id(0x9400, number),
        ));
        checkout["payload"]["lines"][0]["expected_revision"] = json!(rev);
        checkout["payload"]["buyer_country"] = json!("DE");
        let (status, body) = execute(&app, &buyer.token, &checkout).await;
        assert_eq!(status, StatusCode::OK, "checkout {number}: {body}");
        let payment_id = body["result"]["payments"][0]["id"]
            .as_str()
            .expect("payment id")
            .to_string();
        let (status, body) = execute(
            &app,
            &buyer.token,
            &payment_command(&payment_id, 1, "confirmed", 1, 90_000 + number),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "pay {number}: {body}");
    }

    let place_one = |idx: u64| {
        let app_ref = &app;
        let seller_pubky = seller.pubky.clone();
        let listing_agg = listing_agg.clone();
        async move {
            let buyer = new_actor(app_ref).await;
            let rev: i64 =
                sqlx::query_scalar("SELECT server_revision FROM listings WHERE aggregate_id = $1")
                    .bind(&listing_agg)
                    .fetch_one(&app_ref.pool)
                    .await
                    .expect("rev");
            let mut checkout = as_digital_checkout(checkout_command_with_id(
                &seller_pubky,
                &common::indexed_command_id(0x9400, idx),
            ));
            checkout["payload"]["lines"][0]["expected_revision"] = json!(rev);
            checkout["payload"]["buyer_country"] = json!("DE");
            let (status, body) = execute(app_ref, &buyer.token, &checkout).await;
            assert_eq!(status, StatusCode::OK, "checkout {idx}: {body}");
            (
                buyer,
                PendingOrder {
                    order_id: body["result"]["orders"][0]["id"]
                        .as_str()
                        .expect("order id")
                        .to_string(),
                    payment_id: body["result"]["payments"][0]["id"]
                        .as_str()
                        .expect("payment id")
                        .to_string(),
                },
            )
        }
    };
    let (buyer_16, order_16) = place_one(16).await;
    let (buyer_30, order_30) = place_one(17).await;

    // Prepare and register Locks on order 17 BEFORE order 16 confirms.
    let (status, prep_body) = execute(
        &app,
        &buyer_30.token,
        &common::prepare_locks_command(&order_30.payment_id, 90_030),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "prepare 17: {prep_body}");
    let reference = prep_body["result"]["client_reference"]
        .as_str()
        .expect("client reference")
        .to_string();
    let (status, reg_body) = execute(
        &app,
        &buyer_30.token,
        &register_locks_command(
            &order_30.payment_id,
            2,
            TEST_BUNDLE_ID,
            &lock_resource_for(&seller.pubky),
            90_031,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "register 17: {reg_body}");

    // Confirm sale 16 so the seller crosses into the cap (order 17 would exceed
    // the 2,000 EUR annual limit).
    let (status, body) = execute(
        &app,
        &buyer_16.token,
        &payment_command(&order_16.payment_id, 1, "confirmed", 1, 90_016),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "pay 16: {body}");

    // Expire the 30th order's payment window past the live-task hold bound
    // (a registered task with no lookup answer yet stays held up to
    // `LOCKS_LIVE_TASK_HOLD_SECONDS` past `window_expires_at`) so a completed
    // Locks bundle enters the late-money fork and returns
    // LateMoneyOutcome::RefundRequired.
    app.clock
        .advance_seconds(3_700 + app.state.config.locks_live_task_hold_seconds);
    seed_eur(app.clock.now()).await;
    let expired = workers::expire_due_payment_windows(&app.state, app.clock.now())
        .await
        .expect("expire locks order");
    assert_eq!(expired, 1);

    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Completed(Some(echoed_binding(&seller, &reference))),
    );

    // Hold the seller's advisory lock (seed 6381) while the Locks worker
    // processes the late completion, advance the clock +300 s, then release.
    let mut blocker_tx = pool.begin().await.expect("locks seller advisory lock tx");
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 6381))")
        .bind(&seller.pubky)
        .execute(&mut *blocker_tx)
        .await
        .expect("acquire seller advisory lock");

    let state_bg = app.state.clone();
    let locks_bg = locks.clone();
    let pre_lock_now = app.clock.now();
    let worker_task = tokio::spawn(async move {
        workers::verify_due_locks_lifecycles(&state_bg, &locks_bg, pre_lock_now)
            .await
            .expect("locks verification pass")
    });

    wait_for_locks_db_waiter(&pool).await;
    app.clock.advance_seconds(300);
    let post_lock_now = app.clock.now();
    seed_eur(post_lock_now).await;
    blocker_tx.rollback().await.expect("release advisory lock");

    assert_eq!(worker_task.await.expect("worker task joins"), 1);
    let (p_state, review_reason): (String, Option<String>) =
        sqlx::query_as("SELECT state, review_reason FROM payments WHERE id = $1::uuid")
            .bind(&order_30.payment_id)
            .fetch_one(&pool)
            .await
            .expect("payment 30");
    assert_eq!(p_state, "manual_review");
    assert_eq!(review_reason.as_deref(), Some("refund_required"));
    let event_at: chrono::DateTime<chrono::Utc> = sqlx::query_scalar(
        "SELECT occurred_at FROM events \
         WHERE aggregate_id = $1 AND kind = 'payment.manual_review' \
         ORDER BY occurred_at DESC LIMIT 1",
    )
    .bind(format!("payment:{}", order_30.payment_id))
    .fetch_one(&pool)
    .await
    .expect("locks manual_review event");
    let (v_state, completed_at, updated_at): (
        String,
        Option<chrono::DateTime<chrono::Utc>>,
        chrono::DateTime<chrono::Utc>,
    ) = sqlx::query_as(
        "SELECT verification_state, completed_at, updated_at \
         FROM payment_locks_correlations WHERE payment_id = $1::uuid",
    )
    .bind(&order_30.payment_id)
    .fetch_one(&pool)
    .await
    .expect("correlation 30");
    assert_eq!(v_state, "completed");
    assert_eq!(event_at, post_lock_now);
    assert_eq!(
        completed_at,
        Some(post_lock_now),
        "correlation completed_at must match post-advisory-lock refund_required timestamp"
    );
    assert_eq!(
        updated_at, post_lock_now,
        "correlation updated_at must match post-advisory-lock refund_required timestamp"
    );
}

/// Starts pass A, whose lookup stays in flight until the returned handle is
/// notified, then lets the poll interval pass and runs pass B to the end
/// against the fake's current outcome. B claimed the row after A did (as a
/// worker that took over an expired lease would), so A's claim is stale by
/// the time its lookup answers. Returns A's release, A's pass and what B
/// applied.
async fn a_pass_overtaken_by_a_newer_claim(
    app: &TestApp,
    fake: &FakeLocksClient,
) -> (Arc<tokio::sync::Notify>, tokio::task::JoinHandle<u64>, u64) {
    let locks = app.state.locks.clone().expect("locks runtime");
    let before = fake.lookup_count();
    let (release, stale) = start_parked_locks_pass(app, fake).await;
    app.clock.advance_seconds(61);
    let newer = workers::verify_due_locks_lifecycles(&app.state, &locks, app.clock.now())
        .await
        .expect("newer pass");
    assert_eq!(
        fake.lookup_count(),
        before + 2,
        "the newer pass re-claimed the row"
    );
    (release, stale, newer)
}

// Pass A's lookup is in flight when its claim goes stale; pass B re-claims
// the row and records `pending`; then A's late `not_found` arrives. The claim
// generation drops it, so the task still reads as live: the buyer's cancel is
// refused and the window sweep keeps the unit.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_stale_not_found_after_a_newer_claim_saw_the_task_keeps_the_unit(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Status(LocksTaskStatus::Pending),
    );
    let (release, stale, newer) = a_pass_overtaken_by_a_newer_claim(&app, &fake).await;
    assert_eq!(newer, 0);
    assert_eq!(
        correlation_outcome(&app.pool, &order.payment_id).await,
        ("pending".to_string(), Some("pending".to_string()))
    );

    fake.set_outcome(TEST_BUNDLE_ID, LocksLookupOutcome::NotFound);
    release.notify_one();
    assert_eq!(stale.await.expect("stale pass joins"), 0);

    app.clock.advance_seconds(3_600);
    let expired = workers::expire_due_payment_windows(&app.state, app.clock.now())
        .await
        .expect("window sweep");
    assert_eq!(expired, 0, "the sweep keeps the live task's unit");
    let (status, body) = request_cancel(&app, &buyer, &order, 68).await;
    assert_refused_as_live(status, &body);
    assert_eq!(
        order_state(&app.pool, &order.order_id).await,
        "pending_payment"
    );
    assert_eq!(listing_quantities(&app.pool).await, (0, 1, 0));
    assert_eq!(
        payment_state(&app.pool, &order.payment_id).await.0,
        "awaiting_entitlement"
    );
    assert_eq!(
        correlation_outcome(&app.pool, &order.payment_id).await,
        ("pending".to_string(), Some("pending".to_string()))
    );
    assert_eq!(
        observation_history(&app.pool, &order.payment_id).await,
        vec![("pending".to_string(), "none".to_string())]
    );
}

// Pass B records `in_progress` after re-claiming the row; pass A's late
// `pending` is older news and is dropped, so the status never moves back.
// The next poll reads the completed task and confirms the order once.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_stale_pending_after_a_newer_claim_saw_in_progress_is_dropped(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Status(LocksTaskStatus::InProgress),
    );
    let (release, stale, _) = a_pass_overtaken_by_a_newer_claim(&app, &fake).await;

    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Status(LocksTaskStatus::Pending),
    );
    release.notify_one();
    assert_eq!(stale.await.expect("stale pass joins"), 0);
    assert_eq!(
        correlation_outcome(&app.pool, &order.payment_id).await,
        ("pending".to_string(), Some("in_progress".to_string()))
    );

    fake.complete_matching(&app.pool, TEST_BUNDLE_ID, &order.payment_id)
        .await;
    let summary = next_poll(&app, holder).await;
    assert_eq!(summary.locks_completions_applied, 1);
    assert_eq!(
        payment_state(&app.pool, &order.payment_id).await.0,
        "confirmed"
    );
    assert_eq!(order_state(&app.pool, &order.order_id).await, "paid");
    assert_eq!(listing_quantities(&app.pool).await, (0, 0, 1));
    assert_eq!(confirmation_events(&app.pool).await, 1);
    assert_eq!(
        observation_history(&app.pool, &order.payment_id).await,
        vec![
            ("in_progress".to_string(), "none".to_string()),
            ("completed".to_string(), "payment_confirmed".to_string()),
        ]
    );
}

// Pass A's lookup reads the completed task after pass B re-claimed the row
// and recorded `pending`. A applies nothing; the completed task stays so at
// the Lock Server, so the next poll reads it again and confirms the order
// exactly once.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_stale_completion_is_applied_once_by_the_next_poll(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Status(LocksTaskStatus::Pending),
    );
    let (release, stale, _) = a_pass_overtaken_by_a_newer_claim(&app, &fake).await;

    fake.complete_matching(&app.pool, TEST_BUNDLE_ID, &order.payment_id)
        .await;
    release.notify_one();
    assert_eq!(stale.await.expect("stale pass joins"), 0);
    assert_eq!(
        payment_state(&app.pool, &order.payment_id).await.0,
        "awaiting_entitlement"
    );
    assert_eq!(
        correlation_outcome(&app.pool, &order.payment_id).await,
        ("pending".to_string(), Some("pending".to_string()))
    );
    assert_eq!(confirmation_events(&app.pool).await, 0);

    let summary = next_poll(&app, holder).await;
    assert_eq!(summary.locks_completions_applied, 1);
    assert_eq!(
        payment_state(&app.pool, &order.payment_id).await.0,
        "confirmed"
    );
    assert_eq!(order_state(&app.pool, &order.order_id).await, "paid");
    assert_eq!(confirmation_events(&app.pool).await, 1);
    assert_eq!(
        correlation_outcome(&app.pool, &order.payment_id).await,
        ("completed".to_string(), Some("completed".to_string()))
    );
    next_poll(&app, holder).await;
    assert_eq!(confirmation_events(&app.pool).await, 1, "confirmed once");
}

// Pass A's lookup reads the task `failed` after pass B re-claimed the row and
// recorded `in_progress`. A's terminal record is dropped; a failed task
// stays failed at the Lock Server, so the next poll reads it again and ends
// the correlation.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_stale_failure_is_dropped_and_read_again_by_the_next_poll(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Status(LocksTaskStatus::InProgress),
    );
    let (release, stale, _) = a_pass_overtaken_by_a_newer_claim(&app, &fake).await;

    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Status(LocksTaskStatus::Failed),
    );
    release.notify_one();
    assert_eq!(stale.await.expect("stale pass joins"), 0);
    assert_eq!(
        correlation_outcome(&app.pool, &order.payment_id).await,
        ("pending".to_string(), Some("in_progress".to_string()))
    );

    next_poll(&app, holder).await;
    assert_eq!(
        correlation_outcome(&app.pool, &order.payment_id).await,
        ("upstream_failed".to_string(), Some("failed".to_string()))
    );
    assert_eq!(
        observation_history(&app.pool, &order.payment_id).await,
        vec![
            ("in_progress".to_string(), "none".to_string()),
            ("failed".to_string(), "none".to_string()),
        ]
    );
    assert_eq!(
        payment_state(&app.pool, &order.payment_id).await.0,
        "awaiting_entitlement"
    );
}

#[derive(Clone, Copy, Debug)]
enum UnconfirmableCompletion {
    Unbound,
    Malformed,
    Foreign,
}

// A completed task that cannot confirm the payment (no binding, a malformed
// one, or another payment's) parks the payment, starts a bounded retry or
// refuses the correlation. Read by a pass whose claim went stale (pass B
// re-claimed the row and recorded `pending`), it does none of these; the
// next poll reads the same completed task and records it once.
async fn a_stale_unconfirmable_completion_is_dropped_and_read_again(
    pool: PgPool,
    kind: UnconfirmableCompletion,
) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Status(LocksTaskStatus::Pending),
    );
    let (release, stale, _) = a_pass_overtaken_by_a_newer_claim(&app, &fake).await;

    let (completed, state_after, outcome_after, payment_after) = match kind {
        UnconfirmableCompletion::Unbound => (
            LocksLookupOutcome::Completed(None),
            "upstream_failed",
            "binding_missing",
            "manual_review",
        ),
        UnconfirmableCompletion::Malformed => (
            LocksLookupOutcome::CompletedMalformedBinding,
            "pending",
            "retry_binding_malformed",
            "awaiting_entitlement",
        ),
        UnconfirmableCompletion::Foreign => (
            LocksLookupOutcome::Completed(Some(echoed_binding(
                &seller,
                "x9Kq_3-jW0sN8uYv1tB6rZpLmE4cA2dHfG7iOoQwXyU",
            ))),
            "upstream_failed",
            "binding_mismatch",
            "awaiting_entitlement",
        ),
    };
    fake.set_outcome(TEST_BUNDLE_ID, completed);
    release.notify_one();
    assert_eq!(stale.await.expect("stale pass joins"), 0, "{kind:?}");
    assert_eq!(
        correlation_outcome(&app.pool, &order.payment_id).await,
        ("pending".to_string(), Some("pending".to_string())),
        "{kind:?}"
    );
    assert_eq!(
        observation_history(&app.pool, &order.payment_id).await,
        vec![("pending".to_string(), "none".to_string())],
        "{kind:?}"
    );
    assert_eq!(
        payment_state(&app.pool, &order.payment_id).await.0,
        "awaiting_entitlement",
        "{kind:?}"
    );
    assert_eq!(manual_review_events(&app.pool).await, 0, "{kind:?}");

    next_poll(&app, holder).await;
    assert_eq!(
        correlation_outcome(&app.pool, &order.payment_id).await,
        (state_after.to_string(), Some(outcome_after.to_string())),
        "{kind:?}"
    );
    assert_eq!(
        observation_history(&app.pool, &order.payment_id).await,
        vec![
            ("pending".to_string(), "none".to_string()),
            ("completed".to_string(), outcome_after.to_string()),
        ],
        "{kind:?}"
    );
    assert_eq!(
        payment_state(&app.pool, &order.payment_id).await.0,
        payment_after,
        "{kind:?}"
    );
    assert_eq!(confirmation_events(&app.pool).await, 0, "{kind:?}");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_stale_unbound_completion_is_parked_once_by_the_next_poll(pool: PgPool) {
    a_stale_unconfirmable_completion_is_dropped_and_read_again(
        pool,
        UnconfirmableCompletion::Unbound,
    )
    .await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_stale_malformed_completion_starts_its_retry_at_the_next_poll(pool: PgPool) {
    a_stale_unconfirmable_completion_is_dropped_and_read_again(
        pool,
        UnconfirmableCompletion::Malformed,
    )
    .await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_stale_foreign_completion_is_refused_once_by_the_next_poll(pool: PgPool) {
    a_stale_unconfirmable_completion_is_dropped_and_read_again(
        pool,
        UnconfirmableCompletion::Foreign,
    )
    .await;
}

// Pass B re-claimed the row and confirmed the payment; pass A's late answers
// (a failed task, a malformed binding) change nothing about the settled
// payment, its order or its history.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn stale_answers_after_a_newer_claim_settled_change_nothing(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Status(LocksTaskStatus::Pending),
    );
    let locks = app.state.locks.clone().expect("locks runtime");
    let release_failed = fake.park_next_lookup();
    let failed = tokio::spawn({
        let state = app.state.clone();
        let locks = locks.clone();
        let now = app.clock.now();
        async move { workers::verify_due_locks_lifecycles(&state, &locks, now).await }
    });
    while fake.lookup_count() < 1 {
        tokio::task::yield_now().await;
    }
    app.clock.advance_seconds(61);
    let release_malformed = fake.park_next_lookup();
    let malformed = tokio::spawn({
        let state = app.state.clone();
        let locks = locks.clone();
        let now = app.clock.now();
        async move { workers::verify_due_locks_lifecycles(&state, &locks, now).await }
    });
    while fake.lookup_count() < 2 {
        tokio::task::yield_now().await;
    }

    fake.complete_matching(&app.pool, TEST_BUNDLE_ID, &order.payment_id)
        .await;
    app.clock.advance_seconds(61);
    let settled = workers::verify_due_locks_lifecycles(&app.state, &locks, app.clock.now())
        .await
        .expect("settling pass");
    assert_eq!(settled, 1);
    let history = observation_history(&app.pool, &order.payment_id).await;
    assert_eq!(
        history,
        vec![("completed".to_string(), "payment_confirmed".to_string())]
    );

    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Status(LocksTaskStatus::Failed),
    );
    release_failed.notify_one();
    assert_eq!(
        failed
            .await
            .expect("pass joins")
            .expect("stale failed pass"),
        0
    );
    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::CompletedMalformedBinding,
    );
    release_malformed.notify_one();
    assert_eq!(
        malformed
            .await
            .expect("pass joins")
            .expect("stale malformed pass"),
        0
    );

    assert_eq!(
        correlation_outcome(&app.pool, &order.payment_id).await,
        ("completed".to_string(), Some("completed".to_string()))
    );
    assert_eq!(
        observation_history(&app.pool, &order.payment_id).await,
        history
    );
    assert_eq!(
        payment_state(&app.pool, &order.payment_id).await.0,
        "confirmed"
    );
    assert_eq!(order_state(&app.pool, &order.order_id).await, "paid");
    assert_eq!(confirmation_events(&app.pool).await, 1);
    assert_eq!(manual_review_events(&app.pool).await, 0);
}

// Within one claim generation too, a `not_found` after the Lock Server has
// reported the task does not make it read as ended: the status stays
// `pending`, the buyer's cancel is refused and the window sweep keeps the
// unit until the live-task bound.
#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_not_found_after_the_task_was_reported_keeps_the_unit(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let holder = Uuid::new_v4();
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    fake.set_outcome(
        TEST_BUNDLE_ID,
        LocksLookupOutcome::Status(LocksTaskStatus::Pending),
    );
    run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");

    fake.set_outcome(TEST_BUNDLE_ID, LocksLookupOutcome::NotFound);
    next_poll(&app, holder).await;
    assert_eq!(fake.lookup_count(), 2);
    let (status, body) = request_cancel(&app, &buyer, &order, 69).await;
    assert_refused_as_live(status, &body);

    app.clock.advance_seconds(3_600);
    let summary = run_once(&app.state, holder, app.clock.now())
        .await
        .expect("worker pass runs");
    assert_eq!(summary.payment_windows_expired, 0);
    assert_eq!(
        order_state(&app.pool, &order.order_id).await,
        "pending_payment"
    );
    assert_eq!(listing_quantities(&app.pool).await, (0, 1, 0));
    assert_eq!(
        correlation_outcome(&app.pool, &order.payment_id).await,
        ("pending".to_string(), Some("pending".to_string()))
    );
    assert_eq!(
        observation_history(&app.pool, &order.payment_id).await,
        vec![("pending".to_string(), "none".to_string())]
    );
}

async fn start_parked_locks_pass(
    app: &TestApp,
    fake: &FakeLocksClient,
) -> (Arc<tokio::sync::Notify>, tokio::task::JoinHandle<u64>) {
    let before = fake.lookup_count();
    let release = fake.park_next_lookup();
    let state = app.state.clone();
    let now = app.clock.now();
    let pass = tokio::spawn(async move {
        workers::verify_due_locks_lifecycles(&state, state.locks.as_ref().unwrap(), now)
            .await
            .unwrap()
    });
    while fake.lookup_count() == before {
        tokio::task::yield_now().await;
    }
    (release, pass)
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_slow_batch_prefix_does_not_age_the_claim_of_its_next_lookup(pool: PgPool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let mut payments = HashMap::new();
    for i in 0..5 {
        let bundle = bundle_id_with(i);
        let order = registered_digital_locks_order(
            &app,
            &seller,
            &buyer,
            &format!("listing_prefix_{i}"),
            &bundle,
            25_000 + u64::from(i),
        )
        .await;
        fake.set_outcome(
            &bundle,
            LocksLookupOutcome::Status(LocksTaskStatus::Pending),
        );
        payments.insert(bundle, order.payment_id);
    }

    let (mut release_next, pass) = start_parked_locks_pass(&app, &fake).await;
    // Four eight-second responses exceed the default 30-second lease and poll
    // interval. The fifth lookup has just started when the other worker claims.
    for lookup_count in 2..=5 {
        let release = fake.park_next_lookup();
        app.clock.advance_seconds(8);
        release_next.notify_one();
        while fake.lookup_count() < lookup_count {
            tokio::task::yield_now().await;
        }
        release_next = release;
    }
    let bundle = fake.lookups()[4].1.clone();
    let payment = &payments[&bundle];
    workers::verify_due_locks_lifecycles(
        &app.state,
        app.state.locks.as_ref().unwrap(),
        app.clock.now(),
    )
    .await
    .unwrap();
    fake.complete_matching(&app.pool, &bundle, payment).await;
    release_next.notify_one();

    assert_eq!(
        pass.await.unwrap(),
        1,
        "apply the matching completion from the lookup just started"
    );
    assert_eq!(payment_state(&app.pool, payment).await.0, "confirmed");
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn a_short_poll_does_not_displace_a_lookup_within_the_http_timeout(pool: PgPool) {
    let (mut app, fake) = test_app_with_locks(pool).await;
    Arc::make_mut(&mut app.state.config).locks_poll_seconds = 4;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;
    let (release, pass) = start_parked_locks_pass(&app, &fake).await;

    app.clock.advance_seconds(5);
    workers::verify_due_locks_lifecycles(
        &app.state,
        app.state.locks.as_ref().unwrap(),
        app.clock.now(),
    )
    .await
    .unwrap();
    fake.complete_matching(&app.pool, TEST_BUNDLE_ID, &order.payment_id)
        .await;
    app.clock.advance_seconds(3);
    release.notify_one();
    assert_eq!(
        pass.await.unwrap(),
        1,
        "the eight-second successful lookup still owns its claim"
    );
    assert_eq!(fake.lookup_count(), 1);
    assert_eq!(
        payment_state(&app.pool, &order.payment_id).await.0,
        "confirmed"
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn waiting_for_the_task_lease_does_not_age_the_first_lookup(pool: PgPool) {
    verify_after_lock_wait(pool, true).await;
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn waiting_for_a_table_lock_does_not_age_the_first_lookup(pool: PgPool) {
    verify_after_lock_wait(pool, false).await;
}

async fn verify_after_lock_wait(pool: PgPool, block_lease: bool) {
    let (app, fake) = test_app_with_locks(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let order = create_pending_locks_order(&app, &seller, &buyer).await;
    register_locks(&app, &buyer.token, &order, &seller.pubky).await;

    let started = app.clock.now();
    assert!(try_acquire_lease(
        &app.pool,
        workers::TASK_LOCKS_VERIFICATION,
        Uuid::new_v4(),
        started,
        0
    )
    .await
    .unwrap());
    let mut tx = app.pool.begin().await.unwrap();
    let blocking_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    if block_lease {
        sqlx::query("SELECT holder FROM worker_leases WHERE task = $1 FOR UPDATE")
            .bind(workers::TASK_LOCKS_VERIFICATION)
            .execute(&mut *tx)
            .await
            .unwrap();
    } else {
        // Ordinary CREATE INDEX uses SHARE; readers may proceed but claims must wait.
        sqlx::query("LOCK TABLE payment_locks_correlations IN SHARE MODE")
            .execute(&mut *tx)
            .await
            .unwrap();
    }

    let release = fake.park_next_lookup();
    let state = app.state.clone();
    let first =
        tokio::spawn(async move { run_once(&state, Uuid::new_v4(), started).await.unwrap() });
    wait_for_lock_waiters(&app.pool, blocking_pid, 1, "Locks verification pass").await;
    app.clock.advance_seconds(32);
    tx.commit().await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while fake.lookup_count() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the first worker starts the lookup after acquiring the lease");

    let second = run_once(&app.state, Uuid::new_v4(), app.clock.now())
        .await
        .unwrap();
    fake.complete_matching(&app.pool, TEST_BUNDLE_ID, &order.payment_id)
        .await;
    release.notify_one();
    let first = first.await.unwrap();
    assert_eq!(
        fake.lookup_count(),
        1,
        "a fresh lookup keeps its full poll interval"
    );
    assert_eq!(first.locks_completions_applied, 1);
    assert_eq!(second.locks_completions_applied, 0);
}
