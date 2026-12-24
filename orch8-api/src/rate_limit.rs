use std::sync::Arc;
use std::time::Duration;

use axum::extract::Request;
use axum::middleware::Next;
use axum::response::Response;
use moka::sync::Cache;

use crate::auth::TenantContext;
use crate::error::ApiError;

struct TenantCounter {
    tokens: std::sync::atomic::AtomicU64,
}

impl TenantCounter {
    fn new(limit: u64) -> Self {
        Self {
            tokens: std::sync::atomic::AtomicU64::new(limit),
        }
    }

    fn try_acquire(&self) -> bool {
        loop {
            let current = self.tokens.load(std::sync::atomic::Ordering::Relaxed);
            if current == 0 {
                return false;
            }
            if self
                .tokens
                .compare_exchange_weak(
                    current,
                    current - 1,
                    std::sync::atomic::Ordering::Relaxed,
                    std::sync::atomic::Ordering::Relaxed,
                )
                .is_ok()
            {
                return true;
            }
        }
    }
}

#[derive(Clone)]
pub struct RateLimiter {
    mutation_buckets: Cache<String, Arc<TenantCounter>>,
    read_buckets: Cache<String, Arc<TenantCounter>>,
    mutation_limit: u64,
    read_limit: u64,
}

const DEFAULT_MUTATION_LIMIT: u64 = 100;
const DEFAULT_READ_LIMIT: u64 = 500;
const WINDOW: Duration = Duration::from_secs(1);

impl Default for RateLimiter {
    fn default() -> Self {
        Self::new()
    }
}

impl RateLimiter {
    pub fn new() -> Self {
        let mutation_limit = std::env::var("ORCH8_RATE_LIMIT_MUTATIONS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(DEFAULT_MUTATION_LIMIT);
        let read_limit = std::env::var("ORCH8_RATE_LIMIT_READS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(DEFAULT_READ_LIMIT);
        Self {
            mutation_buckets: Cache::builder()
                .time_to_live(WINDOW)
                .max_capacity(10_000)
                .build(),
            read_buckets: Cache::builder()
                .time_to_live(WINDOW)
                .max_capacity(10_000)
                .build(),
            mutation_limit,
            read_limit,
        }
    }
}

fn is_mutation(method: &axum::http::Method) -> bool {
    !matches!(
        *method,
        axum::http::Method::GET | axum::http::Method::HEAD | axum::http::Method::OPTIONS
    )
}

pub async fn rate_limit_middleware(
    axum::extract::State(limiter): axum::extract::State<RateLimiter>,
    request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let tenant_id = request
        .extensions()
        .get::<TenantContext>()
        .map(|ctx| ctx.tenant_id.as_str().to_owned());

    let Some(tenant_key) = tenant_id else {
        return Ok(next.run(request).await);
    };

    let (buckets, limit) = if is_mutation(request.method()) {
        (&limiter.mutation_buckets, limiter.mutation_limit)
    } else {
        (&limiter.read_buckets, limiter.read_limit)
    };

    let counter = buckets
        .entry(tenant_key)
        .or_insert_with(|| Arc::new(TenantCounter::new(limit)))
        .into_value();

    if !counter.try_acquire() {
        let kind = if is_mutation(request.method()) {
            "mutation"
        } else {
            "read"
        };
        return Err(ApiError::RateLimited(format!(
            "tenant {kind} rate limit exceeded ({limit}/s)"
        )));
    }

    Ok(next.run(request).await)
}
