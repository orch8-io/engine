use tower_http::cors::{AllowOrigin, CorsLayer};

use orch8_api::API_V1_PREFIX;

fn parse_cors_origins(origins: &str) -> Vec<http::HeaderValue> {
    origins
        .split(',')
        .map(str::trim)
        .filter(|o| !o.is_empty())
        .filter_map(|o| match o.trim_end_matches('/').parse() {
            Ok(value) => Some(value),
            Err(error) => {
                tracing::warn!(origin = %o, %error, "Ignoring unparseable CORS origin");
                None
            }
        })
        .collect()
}

fn is_embed_cors_path(path: &str) -> bool {
    let path = path.strip_prefix(API_V1_PREFIX).unwrap_or(path);
    path.starts_with("/embed/") && !path.starts_with("/embed/tokens")
}

pub(crate) fn build_cors_layer(origins: &str, embed_origins: &str) -> CorsLayer {
    use http::Method;
    use http::header::{AUTHORIZATION, CONTENT_TYPE, HeaderName};

    let layer = CorsLayer::new()
        .max_age(std::time::Duration::from_secs(7_200))
        .allow_methods([
            Method::GET,
            Method::POST,
            Method::PUT,
            Method::PATCH,
            Method::DELETE,
            Method::OPTIONS,
        ])
        .allow_headers([
            CONTENT_TYPE,
            AUTHORIZATION,
            HeaderName::from_static("x-api-key"),
            HeaderName::from_static("x-tenant-id"),
            HeaderName::from_static("x-orch8-sub-tenant"),
            HeaderName::from_static("x-trigger-secret"),
            HeaderName::from_static("x-trigger-timestamp"),
            HeaderName::from_static("x-trigger-nonce"),
            HeaderName::from_static("x-orch8-signature"),
        ])
        .expose_headers([HeaderName::from_static(orch8_api::license::LICENSE_HEADER)]);

    let api_any = origins.trim() == "*";
    if embed_origins.trim().is_empty() {
        return if api_any {
            layer.allow_origin(AllowOrigin::any())
        } else {
            layer.allow_origin(parse_cors_origins(origins))
        };
    }
    let api_list = parse_cors_origins(origins);
    let embed_any = embed_origins.trim() == "*";
    let embed_list = parse_cors_origins(embed_origins);
    layer.allow_origin(AllowOrigin::predicate(move |origin, parts| {
        api_any
            || api_list.contains(origin)
            || (is_embed_cors_path(parts.uri.path()) && (embed_any || embed_list.contains(origin)))
    }))
}
