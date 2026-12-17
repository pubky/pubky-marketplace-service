//! End-to-end PostgreSQL adoption tests for `pubky-market-specs` v0.3.0
//! threshold shipping rates (`flat_free_over` and `per_item_free_over`),
//! per-group subtotal evaluation across checkout, offers, and auctions, and
//! coexistence with v0.3.0 shop announcement fields.

mod common;

use axum::http::StatusCode;
use marketplace_service::clock::Clock;
use serde_json::{json, Value};
use sqlx::PgPool;

use common::{
    checkout_command_with_id, close_auction_command, counter_offer_command, create_offer_command,
    execute, indexed_command_id, new_actor, offer_action, place_bid_command,
    register_auction_command, register_command, send, test_app_with_homeserver, FakeHomeserver,
    TestActor, TestApp, OFFER_COMMAND_ID,
};

const PROFILE_ID: &str = "pf_v030_thresh";
const LISTING_STOCK: i64 = 50;

fn flat_free_over(rate_id: &str, label: &str, amount_minor: i64, free_over_minor: i64) -> Value {
    json!({
        "pricing": "flat_free_over",
        "rateId": rate_id,
        "label": label,
        "amountMinor": amount_minor,
        "freeOverMinor": free_over_minor,
        "estimatedMinDays": 3,
        "estimatedMaxDays": 7,
    })
}

fn per_item_free_over(
    rate_id: &str,
    label: &str,
    first_minor: i64,
    additional_minor: i64,
    free_over_minor: i64,
) -> Value {
    json!({
        "pricing": "per_item_free_over",
        "rateId": rate_id,
        "label": label,
        "firstMinor": first_minor,
        "additionalMinor": additional_minor,
        "freeOverMinor": free_over_minor,
        "estimatedMinDays": 4,
        "estimatedMaxDays": 9,
    })
}

fn threshold_zones() -> Value {
    json!([
        {
            "zoneId": "us",
            "name": "United States",
            "countries": ["US"],
            "rates": [
                flat_free_over("std_free", "Standard", 799, 25_000),
                per_item_free_over("per_free", "Per-Item Saver", 499, 250, 30_000),
            ],
        },
        {
            "zoneId": "eu",
            "name": "Europe",
            "countries": ["DE"],
            "rates": [
                flat_free_over("eu_free", "EU Flat", 1_500, 20_000),
            ],
        },
    ])
}

fn threshold_profile(seller: &TestActor, zones: Value) -> Value {
    json!({
        "schemaVersion": 1,
        "recordType": "shipping_profile",
        "ownerPubky": seller.pubky,
        "revision": 1,
        "createdAt": "2026-08-19T21:00:00.000Z",
        "updatedAt": "2026-08-19T21:00:00.000Z",
        "profileId": PROFILE_ID,
        "name": "Threshold Worldwide",
        "currency": "USD",
        "exponent": 2,
        "origins": ["US"],
        "excludedCountries": [],
        "source": {
            "provider": "shopify",
            "externalId": "gid://shopify/DeliveryProfile/v030",
            "syncedAt": "2026-08-19T21:00:00.000Z",
        },
        "zones": zones,
    })
}

struct World {
    app: TestApp,
    homeserver: FakeHomeserver,
    seller: TestActor,
    buyer: TestActor,
    sha: String,
}

async fn setup_world(pool: PgPool) -> World {
    let (app, homeserver) = test_app_with_homeserver(pool).await;
    let seller = new_actor(&app).await;
    let buyer = new_actor(&app).await;
    let sha = homeserver.put_shipping_profile(
        &seller.pubky,
        PROFILE_ID,
        &threshold_profile(&seller, threshold_zones()),
    );
    // Shop carries v0.3.0 announcement alongside shipsToCountries.
    homeserver.put_shop_record(
        &seller.pubky,
        json!({
            "schemaVersion": 1,
            "recordType": "shop",
            "ownerPubky": seller.pubky,
            "revision": 1,
            "createdAt": "2026-08-19T20:00:00.000Z",
            "updatedAt": "2026-08-19T21:00:00.000Z",
            "name": "Alice Example Goods",
            "bio": "Quality goods.",
            "location": { "countryCode": "US", "region": "NY" },
            "shippingPolicy": "Ships in 3 days.",
            "returnPolicy": "30-day returns.",
            "vacationMode": false,
            "shipsToCountries": ["US", "DE"],
            "announcement": {
                "text": "Free US shipping on orders $250+",
                "href": "/collections/featured",
                "updatedAt": "2026-08-19T21:00:00.000Z"
            }
        }),
    );
    let mut register = register_command(&seller.pubky, LISTING_STOCK);
    register["payload"]["shipping_profile_id"] = json!(PROFILE_ID);
    homeserver.publish_registration(&register);
    let (status, body) = execute(&app, &seller.token, &register).await;
    assert_eq!(status, StatusCode::OK, "register failed: {body}");
    World {
        app,
        homeserver,
        seller,
        buyer,
        sha,
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn checkout_evaluates_flat_and_per_item_thresholds_per_shipping_group(pool: PgPool) {
    let world = setup_world(pool).await;

    let (health_status, health_body) = send(
        world.app.router.clone(),
        "GET",
        "/health",
        None,
        &Value::Null,
    )
    .await;
    assert_eq!(
        health_status,
        StatusCode::OK,
        "health failed: {health_body}"
    );
    assert_eq!(
        health_body["capabilities"]["shipping_thresholds"],
        json!(true)
    );
    assert_eq!(
        health_body["capabilities"]["max_order_quantity_caps"],
        json!(false)
    );

    // Listing 1 is 12_500 minor units ($125.00), using PROFILE_ID (US std_free freeOver=25_000).
    // Qty 1 => subtotal 12_500 < 25_000 => charged 799.
    let mut below = checkout_command_with_id(&world.seller.pubky, &indexed_command_id(0x9a00, 1));
    below["payload"]["lines"][0]["quantity"] = json!(1);
    below["payload"]["destination_country"] = json!("US");
    below["payload"]["shipping_choices"] = json!([{
        "seller_pubky": world.seller.pubky,
        "profile_id": PROFILE_ID,
        "rate_id": "std_free",
        "profile_sha256": world.sha,
    }]);
    let (status, body) = execute(&world.app, &world.buyer.token, &below).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let order = &body["result"]["orders"][0];
    assert_eq!(order["subtotal"]["amount_minor"], json!(12_500));
    assert_eq!(order["shipping"]["amount_minor"], json!(799));
    assert_eq!(order["total"]["amount_minor"], json!(13_299));

    // Qty 2 => subtotal 25_000 == 25_000 (exact boundary) => waived to 0.
    let mut at_threshold =
        checkout_command_with_id(&world.seller.pubky, &indexed_command_id(0x9a00, 2));
    at_threshold["payload"]["lines"][0]["quantity"] = json!(2);
    at_threshold["payload"]["destination_country"] = json!("US");
    at_threshold["payload"]["shipping_choices"] = json!([{
        "seller_pubky": world.seller.pubky,
        "profile_id": PROFILE_ID,
        "rate_id": "std_free",
        "profile_sha256": world.sha,
    }]);
    let (status, body) = execute(&world.app, &world.buyer.token, &at_threshold).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let order = &body["result"]["orders"][0];
    assert_eq!(order["subtotal"]["amount_minor"], json!(25_000));
    assert_eq!(order["shipping"]["amount_minor"], json!(0));
    assert_eq!(order["total"]["amount_minor"], json!(25_000));

    // Per-item threshold (first 499, add 250, freeOver 30_000):
    // Qty 2 => subtotal 25_000 < 30_000 => 499 + 250 = 749.
    // Qty 3 => subtotal 37_500 >= 30_000 => 0.
    let mut per_below =
        checkout_command_with_id(&world.seller.pubky, &indexed_command_id(0x9a00, 3));
    per_below["payload"]["lines"][0]["quantity"] = json!(2);
    per_below["payload"]["destination_country"] = json!("US");
    per_below["payload"]["shipping_choices"] = json!([{
        "seller_pubky": world.seller.pubky,
        "profile_id": PROFILE_ID,
        "rate_id": "per_free",
        "profile_sha256": world.sha,
    }]);
    let (status, body) = execute(&world.app, &world.buyer.token, &per_below).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["result"]["orders"][0]["shipping"]["amount_minor"],
        json!(749)
    );

    let mut per_above =
        checkout_command_with_id(&world.seller.pubky, &indexed_command_id(0x9a00, 4));
    per_above["payload"]["lines"][0]["quantity"] = json!(3);
    per_above["payload"]["destination_country"] = json!("US");
    per_above["payload"]["shipping_choices"] = json!([{
        "seller_pubky": world.seller.pubky,
        "profile_id": PROFILE_ID,
        "rate_id": "per_free",
        "profile_sha256": world.sha,
    }]);
    let (status, body) = execute(&world.app, &world.buyer.token, &per_above).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["result"]["orders"][0]["shipping"]["amount_minor"],
        json!(0)
    );
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn inline_threshold_zones_validate_bounds_and_price_independently_of_profile_group(
    pool: PgPool,
) {
    let world = setup_world(pool).await;

    // Zero freeOverMinor must be refused by domain validation.
    let mut bad_register = register_command(&world.seller.pubky, 10);
    bad_register["command_id"] = json!(indexed_command_id(0x9b00, 1));
    bad_register["aggregate_id"] = json!(format!("listing:{}_bad_inline", world.seller.pubky));
    bad_register["payload"]["listing_id"] = json!("bad_inline");
    bad_register["payload"]["shipping_zones"] = json!([{
        "zoneId": "us",
        "name": "US",
        "countries": ["US"],
        "rates": [flat_free_over("std", "Standard", 500, 0)]
    }]);
    let (status, body) = execute(&world.app, &world.seller.token, &bad_register).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(body["error"]["code"], json!("INVALID_COMMAND"));

    // Valid inline threshold listing priced at 12_500 with freeOver 20_000.
    let inline_agg = format!("listing:{}_inline_01", world.seller.pubky);
    let mut good_register = register_command(&world.seller.pubky, 10);
    good_register["command_id"] = json!(indexed_command_id(0x9b00, 2));
    good_register["aggregate_id"] = json!(inline_agg);
    good_register["payload"]["listing_id"] = json!("inline_01");
    good_register["payload"]["shipping_zones"] = json!([{
        "zoneId": "us",
        "name": "US",
        "countries": ["US"],
        "rates": [flat_free_over("inline_std", "Inline Standard", 950, 20_000)]
    }]);
    world.homeserver.publish_registration(&good_register);
    let (status, body) = execute(&world.app, &world.seller.token, &good_register).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // Single checkout combining 2x profile listing (25_000 >= 25_000 -> 0) and
    // 1x inline listing (12_500 < 20_000 -> 950). Groups evaluate independently!
    let mut multi = checkout_command_with_id(&world.seller.pubky, &indexed_command_id(0x9b00, 3));
    multi["payload"]["lines"] = json!([
        {
            "listing_aggregate_id": format!("listing:{}_boots_01", world.seller.pubky),
            "expected_revision": 1,
            "quantity": 2,
            "fulfillment": "shipping"
        },
        {
            "listing_aggregate_id": inline_agg,
            "expected_revision": 1,
            "quantity": 1,
            "fulfillment": "shipping"
        }
    ]);
    multi["payload"]["destination_country"] = json!("US");
    multi["payload"]["shipping_choices"] = json!([
        {
            "seller_pubky": world.seller.pubky,
            "profile_id": PROFILE_ID,
            "rate_id": "std_free",
            "profile_sha256": world.sha,
        },
        {
            "seller_pubky": world.seller.pubky,
            "listing_aggregate_id": inline_agg,
            "rate_id": "inline_std",
        }
    ]);
    let (status, body) = execute(&world.app, &world.buyer.token, &multi).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let order = &body["result"]["orders"][0];
    assert_eq!(order["subtotal"]["amount_minor"], json!(37_500));
    assert_eq!(order["shipping"]["amount_minor"], json!(950));
    assert_eq!(order["total"]["amount_minor"], json!(38_450));
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn offer_and_auction_single_line_paths_evaluate_threshold_rates(pool: PgPool) {
    let world = setup_world(pool).await;
    world.homeserver.put_record(
        &world.seller.pubky,
        "boots_01",
        json!({
            "revision": 1,
            "title": "Vintage Boots",
            "sale": {
                "format": "fixed_price",
                "unitPrice": { "amountMinor": 12_500, "currency": "USD", "exponent": 2 },
                "acceptsOffers": true,
            },
            "variants": [{ "id": "boots_01", "options": [], "quantity": LISTING_STOCK, "enabled": true }],
            "fulfillmentMethods": ["shipping"],
            "shippingProfileId": PROFILE_ID,
            "shippingOptions": [{ "pricing": "free" }],
            "ownerPubky": world.seller.pubky,
        }),
    );
    world.app.clock.set(
        chrono::DateTime::from_timestamp_micros(chrono::Utc::now().timestamp_micros()).unwrap(),
    );

    // Offer 2 units @ 10_000 = 20_000 (< 25_000 -> 799 in terms_snapshot).
    let mut create_offer = create_offer_command(&world.seller.pubky, 2);
    create_offer["payload"]["destination_country"] = json!("US");
    create_offer["payload"]["shipping_choice"] = json!({
        "seller_pubky": world.seller.pubky,
        "profile_id": PROFILE_ID,
        "rate_id": "std_free",
        "profile_sha256": world.sha,
    });
    let (status, body) = execute(&world.app, &world.buyer.token, &create_offer).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let offer_id = uuid::Uuid::parse_str(OFFER_COMMAND_ID).expect("offer id");
    let initial_snapshot: Option<Value> =
        sqlx::query_scalar("SELECT terms_snapshot FROM offers WHERE id = $1")
            .bind(offer_id)
            .fetch_one(&world.app.pool)
            .await
            .expect("initial terms_snapshot");
    assert_eq!(
        initial_snapshot.expect("snapshot")["shipping_minor"],
        json!(799)
    );

    // Seller counters to 2 units @ 12_500 = 25_000 (>= 25_000 -> terms_snapshot updates to 0).
    let mut counter = counter_offer_command(1);
    counter["command_id"] = json!(indexed_command_id(0x9c00, 1));
    counter["payload"]["amount"]["amount_minor"] = json!(12_500);
    counter["payload"]["quantity"] = json!(2);
    let (status, body) = execute(&world.app, &world.seller.token, &counter).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let countered_snapshot: Option<Value> =
        sqlx::query_scalar("SELECT terms_snapshot FROM offers WHERE id = $1")
            .bind(offer_id)
            .fetch_one(&world.app.pool)
            .await
            .expect("countered terms_snapshot");
    assert_eq!(
        countered_snapshot.expect("snapshot")["shipping_minor"],
        json!(0)
    );

    // Buyer counters back down to 2 units @ 11_000 = 22_000 (< 25_000 -> terms_snapshot returns to 799).
    let mut counter_down = counter_offer_command(2);
    counter_down["command_id"] = json!(indexed_command_id(0x9c00, 11));
    counter_down["payload"]["amount"]["amount_minor"] = json!(11_000);
    counter_down["payload"]["quantity"] = json!(2);
    let (status, body) = execute(&world.app, &world.buyer.token, &counter_down).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let down_snapshot: Option<Value> =
        sqlx::query_scalar("SELECT terms_snapshot FROM offers WHERE id = $1")
            .bind(offer_id)
            .fetch_one(&world.app.pool)
            .await
            .expect("counter-down terms_snapshot");
    assert_eq!(
        down_snapshot.expect("snapshot")["shipping_minor"],
        json!(799)
    );

    // Seller counters back up to 2 units @ 12_500 = 25_000 (>= 25_000 -> terms_snapshot 0, accept 0).
    let mut counter_up = counter_offer_command(3);
    counter_up["command_id"] = json!(indexed_command_id(0x9c00, 12));
    counter_up["payload"]["amount"]["amount_minor"] = json!(12_500);
    counter_up["payload"]["quantity"] = json!(2);
    let (status, body) = execute(&world.app, &world.seller.token, &counter_up).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let up_snapshot: Option<Value> =
        sqlx::query_scalar("SELECT terms_snapshot FROM offers WHERE id = $1")
            .bind(offer_id)
            .fetch_one(&world.app.pool)
            .await
            .expect("counter-up terms_snapshot");
    assert_eq!(up_snapshot.expect("snapshot")["shipping_minor"], json!(0));

    // Buyer accepts countered offer: shipping must be waived to 0 at 25_000.
    let accept_cmd = offer_action("offer.accept", 4, &indexed_command_id(0x9c00, 2));
    let (status, body) = execute(&world.app, &world.buyer.token, &accept_cmd).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (shipping, subtotal, total): (i64, i64, i64) = sqlx::query_as(
        "SELECT accepted_shipping_minor, accepted_subtotal_minor, accepted_total_minor \
         FROM offers WHERE id = $1",
    )
    .bind(offer_id)
    .fetch_one(&world.app.pool)
    .await
    .expect("accepted offer");
    assert_eq!((shipping, subtotal, total), (0, 25_000, 25_000));

    // Auction 1: high proxy bid (>= free_over_minor) that clears BELOW free_over_minor
    // must still be charged shipping on close (no proxy-bid free-shipping bypass).
    let starts_at = world.app.clock.now() - chrono::Duration::minutes(5);
    let ends_at = world.app.clock.now() + chrono::Duration::hours(2);
    let auction_below_agg = format!("listing:{}_auction_v030_below", world.seller.pubky);
    let mut reg_below = register_auction_command(&world.seller.pubky);
    reg_below["command_id"] = json!(indexed_command_id(0x9c00, 10));
    reg_below["aggregate_id"] = json!(auction_below_agg);
    reg_below["payload"]["listing_id"] = json!("auction_v030_below");
    reg_below["payload"]["auction_terms"]["starts_at"] = json!(starts_at.to_rfc3339());
    reg_below["payload"]["auction_terms"]["ends_at"] = json!(ends_at.to_rfc3339());
    reg_below["payload"]["shipping_zones"] = json!([{
        "zoneId": "us",
        "name": "US",
        "countries": ["US"],
        "rates": [flat_free_over("auc_free", "Auction Standard", 1_200, 15_000)]
    }]);
    world.homeserver.publish_registration(&reg_below);
    let (status, body) = execute(&world.app, &world.seller.token, &reg_below).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // Runner-up bids 12_000; leader places proxy max 20_000 (>= 15_000).
    // Clearing price is min(20_000, 12_000 + 500) = 12_500 (< 15_000).
    let mut low_bid = place_bid_command(&world.seller.pubky, 1, 12_000, 1);
    low_bid["command_id"] = json!(indexed_command_id(0x9c00, 3));
    low_bid["aggregate_id"] = json!(auction_below_agg);
    low_bid["payload"]["destination_country"] = json!("US");
    low_bid["payload"]["shipping_choice"] = json!({
        "seller_pubky": world.seller.pubky,
        "listing_aggregate_id": auction_below_agg,
        "rate_id": "auc_free",
    });
    let (status, body) = execute(&world.app, &world.buyer.token, &low_bid).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let bidder2 = new_actor(&world.app).await;
    let mut high_proxy_bid = place_bid_command(&world.seller.pubky, 2, 20_000, 2);
    high_proxy_bid["command_id"] = json!(indexed_command_id(0x9c00, 4));
    high_proxy_bid["aggregate_id"] = json!(auction_below_agg);
    high_proxy_bid["payload"]["destination_country"] = json!("US");
    high_proxy_bid["payload"]["shipping_choice"] = json!({
        "seller_pubky": world.seller.pubky,
        "listing_aggregate_id": auction_below_agg,
        "rate_id": "auc_free",
    });
    let (status, body) = execute(&world.app, &bidder2.token, &high_proxy_bid).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    // Stored bid quote must not prematurely freeze 0 or leak proxy ceiling.
    let high_quote: Option<Value> =
        sqlx::query_scalar("SELECT shipping_quote FROM bids WHERE id = $1::uuid")
            .bind(indexed_command_id(0x9c00, 4))
            .fetch_one(&world.app.pool)
            .await
            .expect("high bid quote");
    assert_eq!(high_quote.expect("quote")["amount_minor"], json!(1_200));

    // Advance past auction end and close: clearing price 12_500 < 15_000 -> charged 1_200.
    world.app.clock.advance_seconds(3 * 60 * 60);
    let mut close_below = close_auction_command(&world.seller.pubky, 3, 951);
    close_below["aggregate_id"] = json!(auction_below_agg);
    let (status, body) = execute(&world.app, &world.seller.token, &close_below).await;
    assert_eq!(status, StatusCode::OK, "close below failed: {body}");
    let order_below = &body["result"]["order"];
    assert_eq!(order_below["buyer_pubky"], json!(bidder2.pubky));
    assert_eq!(order_below["subtotal"]["amount_minor"], json!(12_500));
    assert_eq!(order_below["shipping"]["amount_minor"], json!(1_200));
    assert_eq!(order_below["total"]["amount_minor"], json!(13_700));
    assert_eq!(
        order_below["shipping_quotes"][0]["amount_minor"],
        json!(1_200)
    );
    assert!(
        order_below["shipping_quotes"][0]
            .get("settlement_rate")
            .is_none(),
        "internal settlement_rate must be stripped from orders.shipping_quotes"
    );

    // Auction 2: clearing price >= free_over_minor (15_000) waives shipping to 0 on close.
    let starts_at_2 = world.app.clock.now() - chrono::Duration::minutes(5);
    let ends_at_2 = world.app.clock.now() + chrono::Duration::hours(2);
    let auction_free_agg = format!("listing:{}_auction_v030_free", world.seller.pubky);
    let mut reg_free = register_auction_command(&world.seller.pubky);
    reg_free["command_id"] = json!(indexed_command_id(0x9c00, 20));
    reg_free["aggregate_id"] = json!(auction_free_agg);
    reg_free["payload"]["listing_id"] = json!("auction_v030_free");
    reg_free["payload"]["auction_terms"]["starts_at"] = json!(starts_at_2.to_rfc3339());
    reg_free["payload"]["auction_terms"]["ends_at"] = json!(ends_at_2.to_rfc3339());
    reg_free["payload"]["shipping_zones"] = json!([{
        "zoneId": "us",
        "name": "US",
        "countries": ["US"],
        "rates": [flat_free_over("auc_free", "Auction Standard", 1_200, 15_000)]
    }]);
    world.homeserver.publish_registration(&reg_free);
    let (status, body) = execute(&world.app, &world.seller.token, &reg_free).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // Runner-up bids 14_500; leader bids 16_000 -> clearing price = min(16_000, 14_500 + 500) = 15_000.
    let mut bid_a = place_bid_command(&world.seller.pubky, 1, 14_500, 1);
    bid_a["command_id"] = json!(indexed_command_id(0x9c00, 21));
    bid_a["aggregate_id"] = json!(auction_free_agg);
    bid_a["payload"]["destination_country"] = json!("US");
    bid_a["payload"]["shipping_choice"] = json!({
        "seller_pubky": world.seller.pubky,
        "listing_aggregate_id": auction_free_agg,
        "rate_id": "auc_free",
    });
    let (status, body) = execute(&world.app, &world.buyer.token, &bid_a).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let mut bid_b = place_bid_command(&world.seller.pubky, 2, 16_000, 2);
    bid_b["command_id"] = json!(indexed_command_id(0x9c00, 22));
    bid_b["aggregate_id"] = json!(auction_free_agg);
    bid_b["payload"]["destination_country"] = json!("US");
    bid_b["payload"]["shipping_choice"] = json!({
        "seller_pubky": world.seller.pubky,
        "listing_aggregate_id": auction_free_agg,
        "rate_id": "auc_free",
    });
    let (status, body) = execute(&world.app, &bidder2.token, &bid_b).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    world.app.clock.advance_seconds(3 * 60 * 60);
    let mut close_free = close_auction_command(&world.seller.pubky, 3, 952);
    close_free["aggregate_id"] = json!(auction_free_agg);
    let (status, body) = execute(&world.app, &world.seller.token, &close_free).await;
    assert_eq!(status, StatusCode::OK, "close free failed: {body}");
    let order_free = &body["result"]["order"];
    assert_eq!(order_free["buyer_pubky"], json!(bidder2.pubky));
    assert_eq!(order_free["subtotal"]["amount_minor"], json!(15_000));
    assert_eq!(order_free["shipping"]["amount_minor"], json!(0));
    assert_eq!(order_free["total"]["amount_minor"], json!(15_000));
    assert_eq!(order_free["shipping_quotes"][0]["amount_minor"], json!(0));
    assert!(
        order_free["shipping_quotes"][0]
            .get("settlement_rate")
            .is_none(),
        "internal settlement_rate must be stripped from orders.shipping_quotes"
    );
}
