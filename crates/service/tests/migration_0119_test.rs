mod common;

use marketplace_service::handlers::BitcoinReviewNotice;
use sqlx::PgPool;
use uuid::Uuid;

const SELLER: &str = "adjnbqbam6b6nkcjp8iarxorjmqycxo6cwfzxspeyxaqjxmnjdcy";

async fn insert(pool: &PgPool, review_reason: Option<&str>) -> Result<(), sqlx::Error> {
    let event_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO events (id, command_id, aggregate_id, revision, actor_pubky, kind, \
         occurred_at) VALUES ($1, $2, $3, 1, 'system', 'payment.manual_review', now())",
    )
    .bind(event_id)
    .bind(Uuid::new_v4())
    .bind(format!("payment:{}", Uuid::new_v4()))
    .execute(pool)
    .await?;
    sqlx::query(
        "INSERT INTO notifications (id, event_id, recipient_pubky, actor_pubky, type, \
         aggregate_id, review_reason, created_at) \
         VALUES ($1, $2, $3, 'system', 'bitcoin_manual_review', $4, $5, now())",
    )
    .bind(Uuid::new_v4())
    .bind(event_id)
    .bind(SELLER)
    .bind(format!("order:{}", Uuid::new_v4()))
    .bind(review_reason)
    .execute(pool)
    .await
    .map(|_| ())
}

/// The check allows it; the service has no notice for it.
const UNUSED: &str = "used_elsewhere";

const REVIEW_REASONS: [&str; 5] = [
    "late_settlement",
    "amount_mismatch",
    "confirmation_failed",
    "seller_confirmation_window_elapsed",
    "seller_response_overdue",
];

#[test]
fn the_notice_vocabulary_is_in_the_0119_check() {
    let notices: Vec<&str> = BitcoinReviewNotice::ALL
        .into_iter()
        .map(BitcoinReviewNotice::as_str)
        .collect();
    assert_eq!(notices, REVIEW_REASONS);
    for reason in REVIEW_REASONS {
        assert_eq!(
            BitcoinReviewNotice::parse(reason).map(BitcoinReviewNotice::as_str),
            Some(reason)
        );
    }
    for reason in ["refund_required", UNUSED] {
        assert_eq!(BitcoinReviewNotice::parse(reason), None);
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn migration_0119_bounds_notification_review_reasons_and_is_rerunnable(pool: PgPool) {
    for reason in [None, Some(UNUSED)]
        .into_iter()
        .chain(REVIEW_REASONS.map(Some))
    {
        insert(&pool, reason)
            .await
            .unwrap_or_else(|error| panic!("{reason:?} must insert: {error}"));
    }

    sqlx::raw_sql(include_str!(
        "../migrations/0119_usdt_used_elsewhere_review.sql"
    ))
    .execute(&pool)
    .await
    .expect("0119 must be directly rerunnable");
    let (rows,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM notifications")
        .fetch_one(&pool)
        .await
        .expect("count");
    assert_eq!(rows, 7, "rerunning keeps existing rows");

    for reason in ["refund_required", "", "LATE_SETTLEMENT"] {
        let error = insert(&pool, Some(reason))
            .await
            .expect_err("an unknown review reason must be refused");
        assert!(
            error
                .to_string()
                .contains("notifications_review_reason_check"),
            "{reason:?}: {error}"
        );
    }
}

#[sqlx::test(migrator = "marketplace_service::TEST_MIGRATOR")]
async fn migration_0119_bounds_payment_review_reasons(pool: PgPool) {
    let app = common::test_app(pool.clone()).await;
    let seller = common::new_actor(&app).await;
    let buyer = common::new_actor(&app).await;
    let order = common::create_paid_order(&app, &seller, &buyer).await;
    let set = async |reason: &str| {
        sqlx::query("UPDATE payments SET review_reason = $2 WHERE order_id = $1::uuid")
            .bind(&order.order_id)
            .bind(reason)
            .execute(&pool)
            .await
    };
    for reason in [
        "late_settlement",
        "refund_required",
        "amount_mismatch",
        UNUSED,
        "unpinned_legacy",
        "upstream_inconsistent",
    ] {
        set(reason)
            .await
            .unwrap_or_else(|error| panic!("{reason} must be stored: {error}"));
    }
    for reason in ["confirmation_failed", "", "LATE_SETTLEMENT"] {
        let error = set(reason)
            .await
            .expect_err("an unknown review reason must be refused");
        assert!(
            error.to_string().contains("payments_review_reason_check"),
            "{reason:?}: {error}"
        );
    }
}
