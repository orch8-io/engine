//! Static LLM model pricing table used to estimate USD cost from token usage.
//!
//! Prices are **estimates** in USD per 1M text tokens. The 2026-12-24
//! refresh uses uncached standard rates in effect at the time, with the
//! short-context tier where applicable. Older estimates remain available
//! for historical model IDs. The table powers `GET /usage` cost estimates and
//! [tenant spend budgets](crate::tenant_budgets) without calling providers.
//! Deployments can extend the table at process start via `ORCH8_MODEL_PRICING`
//! (a JSON object merged over the defaults, see [`price_for_model`]).

use std::collections::HashMap;
use std::sync::OnceLock;

use serde::Deserialize;

/// USD price per 1M input/output tokens for a single model family.
#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
pub struct ModelPrice {
    /// USD per 1M input (prompt) tokens.
    pub input_per_1m: f64,
    /// USD per 1M output (completion) tokens.
    pub output_per_1m: f64,
}

/// Default pricing table: model-name prefix → (input, output) USD per 1M
/// tokens. Entries are matched by longest normalized prefix, so versioned
/// names like `gpt-4o-2024-08-06` or `claude-sonnet-4-6` resolve to their
/// family entry.
const DEFAULT_PRICES: &[(&str, ModelPrice)] = &[
    // OpenAI: https://developers.openai.com/api/docs/pricing
    ("gpt-6.3-astra", price(8.00, 40.00)),
    ("gpt-6.2-cyber", price(40.00, 200.00)),
    ("gpt-6.2-astra", price(8.00, 40.00)),
    ("gpt-6.2-sol", price(2.00, 10.00)),
    ("gpt-6.1-sol", price(2.00, 10.00)),
    ("gpt-6.1-terra", price(1.00, 5.00)),
    ("gpt-6-astra", price(10.00, 50.00)),
    ("gpt-6-sol", price(2.00, 10.00)),
    ("gpt-6-luna", price(0.10, 0.50)),
    ("gpt-6-cyber", price(20.00, 100.00)),
    ("gpt-6-rosalind", price(10.00, 50.00)),
    ("chat-latest", price(5.00, 30.00)),
    // https://developers.openai.com/api/docs/models/gpt-5.6-sol
    ("gpt-5.6", price(5.00, 30.00)),
    ("gpt-5.6-sol", price(5.00, 30.00)),
    ("gpt-5.6-terra", price(2.00, 12.00)),
    ("gpt-5.6-luna", price(0.20, 1.20)),
    ("gpt-5.5", price(5.00, 30.00)),
    ("gpt-5.5-pro", price(30.00, 180.00)),
    ("gpt-5.4", price(2.50, 15.00)),
    ("gpt-5.4-mini", price(0.75, 4.50)),
    ("gpt-5.4-nano", price(0.20, 1.25)),
    ("gpt-5.4-pro", price(30.00, 180.00)),
    ("gpt-5.3-codex", price(1.75, 14.00)),
    ("gpt-5.2", price(1.75, 14.00)),
    ("gpt-5.2-pro", price(21.00, 168.00)),
    ("gpt-5.1", price(1.25, 10.00)),
    ("gpt-5", price(1.25, 10.00)),
    ("gpt-5-pro", price(15.00, 120.00)),
    ("gpt-5-mini", price(0.25, 2.00)),
    ("gpt-5-nano", price(0.05, 0.40)),
    ("gpt-4o", price(2.50, 10.00)),
    ("gpt-4o-mini", price(0.15, 0.60)),
    ("gpt-4.1", price(2.00, 8.00)),
    ("gpt-4.1-mini", price(0.40, 1.60)),
    ("gpt-4.1-nano", price(0.10, 0.40)),
    ("gpt-4-turbo", price(10.00, 30.00)),
    ("gpt-3.5-turbo", price(0.50, 1.50)),
    ("o1", price(15.00, 60.00)),
    ("o3", price(2.00, 8.00)),
    ("o3-pro", price(20.00, 80.00)),
    ("o3-mini", price(1.10, 4.40)),
    ("o4-mini", price(1.10, 4.40)),
    // Anthropic: https://platform.claude.com/docs/en/about-claude/pricing
    ("claude-fable-5-2", price(8.00, 40.00)),
    ("claude-fable-5-1", price(10.00, 50.00)),
    ("claude-fable-5", price(10.00, 50.00)),
    ("claude-mythos-5-2", price(8.00, 40.00)),
    ("claude-mythos-5-1", price(10.00, 50.00)),
    ("claude-mythos-5", price(10.00, 50.00)),
    ("claude-opus-5-6", price(4.00, 20.00)),
    ("claude-opus-5-5", price(4.00, 20.00)),
    ("claude-opus-5", price(5.00, 25.00)),
    ("claude-sonnet-5-6", price(2.00, 10.00)),
    ("claude-sonnet-5-5", price(2.00, 10.00)),
    ("claude-sonnet-5", price(2.00, 10.00)),
    ("claude-opus-4-8", price(5.00, 25.00)),
    ("claude-opus-4-7", price(5.00, 25.00)),
    ("claude-opus-4-6", price(5.00, 25.00)),
    ("claude-opus-4-5", price(5.00, 25.00)),
    ("claude-opus-4-1", price(15.00, 75.00)),
    ("claude-sonnet-4-6", price(3.00, 15.00)),
    ("claude-sonnet-4-5", price(3.00, 15.00)),
    ("claude-opus-4", price(15.00, 75.00)),
    ("claude-sonnet-4", price(3.00, 15.00)),
    ("claude-haiku", price(1.00, 5.00)),
    ("claude-haiku-5-5", price(0.10, 0.50)),
    ("claude-haiku-4-5", price(1.00, 5.00)),
    ("claude-3-5-sonnet", price(3.00, 15.00)),
    ("claude-3-5-haiku", price(0.80, 4.00)),
    ("claude-3-7-sonnet", price(3.00, 15.00)),
    ("claude-3-opus", price(15.00, 75.00)),
    // Google: https://aistudio.google.com/docs/pricing
    // Existing projects using the deprecated Argon ID route to Carbon.
    ("gemini-4-carbon", price(4.00, 20.00)),
    ("gemini-4-argon", price(4.00, 20.00)),
    ("gemini-4-neon", price(3.00, 15.00)),
    ("gemini-helium", price(1.50, 7.50)),
    ("gemini-4-hydrogen", price(1.50, 7.50)),
    // Promotional Flash rates are listed through 2026-12-31.
    ("gemini-3.8-flash", price(0.75, 3.75)),
    ("gemini-3.7-flash", price(0.75, 3.75)),
    ("gemini-3.6-flash", price(0.75, 3.75)),
    ("gemini-3.5-flash", price(1.50, 9.00)),
    ("gemini-3.5-flash-lite", price(0.30, 2.50)),
    ("gemini-3.1-pro", price(2.00, 12.00)),
    ("gemini-3.1-flash-lite", price(0.25, 1.50)),
    ("gemini-3-flash-preview", price(0.50, 3.00)),
    ("gemini-2.5-pro", price(1.25, 10.00)),
    ("gemini-2.5-flash", price(0.30, 2.50)),
    ("gemini-2.5-flash-lite", price(0.10, 0.40)),
    ("gemini-2.0-flash", price(0.10, 0.40)),
    ("gemini-1.5-pro", price(1.25, 5.00)),
    ("gemini-1.5-flash", price(0.075, 0.30)),
    // DeepSeek peak, uncached rates.
    // https://api-docs.deepseek.com/quick_start/pricing/
    ("deepseek-flash", price(0.30, 1.20)),
    ("deepseek-v4.1-flash", price(0.30, 1.20)),
    ("deepseek-v4-flash", price(0.30, 1.20)),
    ("deepseek-v4-pro", price(1.32, 3.96)),
    // Keep the existing estimates for historical usage under retired IDs.
    // https://api-docs.deepseek.com/news/news260424/
    ("deepseek-chat", price(0.14, 0.28)),
    ("deepseek-reasoner", price(0.14, 0.28)),
    // Mistral: https://docs.mistral.ai/inference/pricing
    ("mistral-5-flash", price(0.21, 0.60)),
    ("mistral-5-0-flash", price(0.21, 0.60)),
    ("mistral-5-nano", price(0.105, 0.30)),
    ("mistral-5-0-nano", price(0.105, 0.30)),
    ("deepseek-v4-1-flash-1017", price(0.30, 1.20)),
    ("mistral-large-4", price(0.70, 2.10)),
    ("mistral-large-latest", price(0.70, 2.10)),
    ("mistral-large-3", price(0.50, 1.50)),
    ("mistral-medium-3.5", price(1.50, 7.50)),
    ("mistral-medium-3-5", price(1.50, 7.50)),
    ("mistral-small-4", price(0.15, 0.60)),
    ("ministral-3-14b", price(0.20, 0.20)),
    ("ministral-3-8b", price(0.15, 0.15)),
    ("ministral-3-3b", price(0.10, 0.10)),
    ("mistral-large", price(0.50, 1.50)),
    ("mistral-medium", price(1.50, 7.50)),
    ("mistral-small", price(0.15, 0.60)),
    ("zai-glm-5-4", price(1.40, 4.40)),
    ("zai-glm-5-3", price(1.40, 4.40)),
    ("zai-glm-5-3-flash", price(0.15, 0.50)),
    // Meta reference rates: Amazon Bedrock on demand in us-east-1.
    ("llama-4-scout", price(0.17, 0.66)),
    ("llama-4-maverick", price(0.24, 0.97)),
    ("llama-3.3-70b", price(0.72, 0.72)),
    ("llama-3.1-70b", price(0.72, 0.72)),
    ("llama-3.1-8b", price(0.22, 0.22)),
    // Historical estimate.
    ("llama-3.1-405b", price(3.50, 3.50)),
    // xAI: https://docs.x.ai/developers/pricing
    ("grok-4.7", price(2.00, 6.00)),
    ("grok-4.6", price(2.00, 6.00)),
    ("grok-4.5", price(2.00, 6.00)),
    ("grok-4.3", price(1.25, 2.50)),
    ("grok-4.20-0309-reasoning", price(1.25, 2.50)),
    ("grok-4.20-0309-non-reasoning", price(1.25, 2.50)),
    ("grok-4.20-multi-agent-0309", price(1.25, 2.50)),
    ("grok-3", price(3.00, 15.00)),
    ("grok-3-mini", price(0.30, 0.50)),
    ("grok-2", price(2.00, 10.00)),
    // Alibaba Model Studio international USD list rates where available.
    // https://www.alibabacloud.com/help/en/model-studio/model-pricing
    ("qwen4-max", price(1.50, 4.50)),
    ("qwen3.8-max", price(2.00, 6.00)),
    ("qwen3.8-flash", price(0.15, 0.47)),
    ("qwen3.7-max", price(2.50, 7.50)),
    ("qwen3.7-plus", price(0.40, 1.60)),
    ("qwen3.7-flash", price(0.03, 0.13)),
    ("qwen3.6-plus", price(0.50, 3.00)),
    ("qwen3.6-flash", price(0.25, 1.50)),
    ("qwen3.5-plus", price(0.40, 2.40)),
    ("qwen3.5-flash", price(0.10, 0.40)),
    // Mainland USD reference rate for this legacy model.
    ("qwen-max", price(0.345, 1.377)),
    ("qwen-plus", price(0.40, 1.20)),
    ("qwen-turbo", price(0.05, 0.20)),
    // Cohere reference rates: https://openrouter.ai/provider/cohere
    ("command-a", price(2.50, 10.00)),
    ("command-a-plus", price(0.30, 1.50)),
    ("command-r", price(0.15, 0.60)),
    ("command-r-plus", price(2.50, 10.00)),
    ("command-r7b", price(0.0375, 0.15)),
    // Amazon Bedrock on demand in us-east-1, with a distinct global profile.
    // https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonBedrock/current/us-east-1/index.json
    ("nova-2-lite", price(0.33, 2.75)),
    ("amazon.nova-2-lite", price(0.33, 2.75)),
    ("us.amazon.nova-2-lite", price(0.33, 2.75)),
    ("global.amazon.nova-2-lite", price(0.30, 2.50)),
    ("nova-pro", price(0.80, 3.20)),
    ("nova-lite", price(0.06, 0.24)),
    ("nova-micro", price(0.035, 0.14)),
    ("amazon.nova-pro", price(0.80, 3.20)),
    ("amazon.nova-lite", price(0.06, 0.24)),
    ("amazon.nova-micro", price(0.035, 0.14)),
    // Groq: https://console.groq.com/docs/models
    ("gpt-oss-120b", price(0.33, 0.71)),
    ("gpt-oss-20b", price(0.17, 0.36)),
    ("gpt-oss-safeguard-20b", price(0.17, 0.36)),
    ("qwen3.8-27b", price(0.80, 4.00)),
    // Perplexity Sonar token rates: https://openrouter.ai/perplexity/sonar-pro
    ("sonar", price(1.00, 1.00)),
    ("sonar-pro", price(3.00, 15.00)),
    ("sonar-pro-search", price(3.00, 15.00)),
    ("sonar-reasoning-pro", price(2.00, 8.00)),
    ("sonar-deep-research", price(2.00, 8.00)),
];

/// `const`-context constructor so [`DEFAULT_PRICES`] stays readable.
const fn price(input_per_1m: f64, output_per_1m: f64) -> ModelPrice {
    ModelPrice {
        input_per_1m,
        output_per_1m,
    }
}

/// Env var holding pricing overrides: a JSON object of
/// `{"model-prefix": {"input_per_1m": <f64>, "output_per_1m": <f64>}}`
/// merged over the built-in defaults (replacing existing entries, adding new
/// ones). Read once on first use; invalid JSON logs a warning and is ignored.
pub const PRICING_ENV_VAR: &str = "ORCH8_MODEL_PRICING";

/// Build the effective pricing table: defaults merged with optional JSON
/// overrides (keys are normalized to lowercase). Invalid JSON logs a warning
/// and yields the defaults unchanged.
fn build_table(overrides_json: Option<&str>) -> HashMap<String, ModelPrice> {
    let mut table: HashMap<String, ModelPrice> = DEFAULT_PRICES
        .iter()
        .map(|(name, p)| (name.to_lowercase(), *p))
        .collect();

    if let Some(json) = overrides_json {
        match serde_json::from_str::<HashMap<String, ModelPrice>>(json) {
            Ok(overrides) => {
                for (name, p) in overrides {
                    if name.trim().is_empty()
                        || !p.input_per_1m.is_finite()
                        || !p.output_per_1m.is_finite()
                        || p.input_per_1m < 0.0
                        || p.output_per_1m < 0.0
                    {
                        tracing::warn!(model = %name, "ignoring invalid model pricing override");
                        continue;
                    }
                    table.insert(name.to_lowercase(), p);
                }
            }
            Err(e) => {
                tracing::error!(
                    error = %e,
                    "invalid {PRICING_ENV_VAR} JSON; using default model pricing"
                );
            }
        }
    }
    table
}

/// The process-wide pricing table, initialised once from defaults +
/// `ORCH8_MODEL_PRICING`.
fn pricing_table() -> &'static HashMap<String, ModelPrice> {
    static TABLE: OnceLock<HashMap<String, ModelPrice>> = OnceLock::new();
    TABLE.get_or_init(|| build_table(std::env::var(PRICING_ENV_VAR).ok().as_deref()))
}

/// Normalize a model identifier for table lookup: trim, lowercase, and drop
/// any provider path prefix (`anthropic/claude-sonnet-4` → `claude-sonnet-4`).
fn normalize(model: &str) -> String {
    let trimmed = model.trim().to_lowercase();
    match trimmed.rsplit_once('/') {
        Some((_, name)) => name.to_string(),
        None => trimmed,
    }
}

/// Longest-prefix lookup against `table` for an already-normalized name.
///
/// A table key matches when it is a prefix of `normalized` and the remainder
/// is empty or starts at a separator (non-alphanumeric), so `gpt-4o-mini`
/// never falls back to the `gpt-4o` entry while `gpt-4o-2024-08-06` does.
/// Among matches the longest key wins.
fn lookup(table: &HashMap<String, ModelPrice>, normalized: &str) -> Option<ModelPrice> {
    table
        .iter()
        .filter(|(key, _)| {
            normalized.starts_with(key.as_str())
                && normalized[key.len()..]
                    .chars()
                    .next()
                    .is_none_or(|c| !c.is_ascii_alphanumeric())
        })
        .max_by_key(|(key, _)| key.len())
        .map(|(_, p)| *p)
}

/// Look up the estimated price for `model` (case-insensitive, longest-prefix
/// match after normalization). Returns `None` for unknown models.
pub fn price_for_model(model: &str) -> Option<ModelPrice> {
    lookup(pricing_table(), &normalize(model))
}

/// Estimate the USD cost of `input_tokens`/`output_tokens` against `model`'s
/// table entry. Returns `None` when the model is unknown. The result is an
/// **estimate** — list prices only, no caching/batch/tier discounts.
pub fn estimate_cost_usd(model: &str, input_tokens: i64, output_tokens: i64) -> Option<f64> {
    if input_tokens < 0 || output_tokens < 0 {
        return None;
    }
    let p = price_for_model(model)?;
    #[allow(clippy::cast_precision_loss)]
    let cost = (input_tokens as f64 / 1_000_000.0) * p.input_per_1m
        + (output_tokens as f64 / 1_000_000.0) * p.output_per_1m;
    cost.is_finite().then_some(cost)
}

#[cfg(test)]
// Exact float comparison is intentional here: the assertions compare values
// copied verbatim from the constant pricing table, not computed results.
#[allow(clippy::float_cmp)]
mod tests {
    use super::*;

    #[test]
    fn exact_match_basic_models() {
        let p = price_for_model("gpt-4o").unwrap();
        assert_eq!((p.input_per_1m, p.output_per_1m), (2.50, 10.00));
        let p = price_for_model("claude-opus-4").unwrap();
        assert_eq!((p.input_per_1m, p.output_per_1m), (15.00, 75.00));
    }

    #[test]
    fn prices_current_models_across_provider_families() {
        let expected = [
            ("openai/gpt-6.3-astra", (8.00, 40.00)),
            ("gpt-6.2-cyber", (40.00, 200.00)),
            ("gpt-6-cyber", (20.00, 100.00)),
            ("gpt-6-rosalind", (10.00, 50.00)),
            ("openai/chat-latest", (5.00, 30.00)),
            ("gpt-6.2-astra", (8.00, 40.00)),
            ("gpt-6-astra", (10.00, 50.00)),
            ("gpt-5.6", (5.00, 30.00)),
            ("gpt-5.6-sol", (5.00, 30.00)),
            ("gpt-5.6-terra", (2.00, 12.00)),
            ("gpt-5.6-luna", (0.20, 1.20)),
            ("claude-haiku-5-5", (0.10, 0.50)),
            ("claude-fable-5-2", (8.00, 40.00)),
            ("anthropic/claude-opus-5-6", (4.00, 20.00)),
            ("claude-sonnet-5-6", (2.00, 10.00)),
            ("claude-sonnet-5", (2.00, 10.00)),
            ("gemini-4-carbon", (4.00, 20.00)),
            ("gemini-4-argon", (4.00, 20.00)),
            ("models/gemini-helium", (1.50, 7.50)),
            ("gemini-3.7-flash", (0.75, 3.75)),
            ("deepseek-flash", (0.30, 1.20)),
            ("deepseek-v4.1-flash-1214", (0.30, 1.20)),
            ("deepseek-v4-1-flash-1017", (0.30, 1.20)),
            ("deepseek-v4-flash", (0.30, 1.20)),
            ("deepseek-v4-pro", (1.32, 3.96)),
            ("mistral-5-flash", (0.21, 0.60)),
            ("mistral-5-0-flash", (0.21, 0.60)),
            ("mistral-5-nano", (0.105, 0.30)),
            ("mistral-5-0-nano", (0.105, 0.30)),
            ("zai-glm-5-4", (1.40, 4.40)),
            ("mistral-small-4", (0.15, 0.60)),
            ("mistral-large-latest", (0.70, 2.10)),
            ("mistral-large-2512", (0.50, 1.50)),
            ("llama-4-maverick", (0.24, 0.97)),
            ("llama-3.1-8b", (0.22, 0.22)),
            ("grok-4.6", (2.00, 6.00)),
            ("grok-4.20-0309-reasoning", (1.25, 2.50)),
            ("qwen3.7-plus", (0.40, 1.60)),
            ("qwen3.6-flash", (0.25, 1.50)),
            ("command-a", (2.50, 10.00)),
            ("cohere/command-a-plus", (0.30, 1.50)),
            ("nova-micro", (0.035, 0.14)),
            ("amazon.nova-2-lite-v1:0", (0.33, 2.75)),
            ("global.amazon.nova-2-lite-v1:0", (0.30, 2.50)),
            ("openai/gpt-oss-120b", (0.33, 0.71)),
            ("openai/gpt-oss-20b", (0.17, 0.36)),
            ("openai/gpt-oss-safeguard-20b", (0.17, 0.36)),
            ("perplexity/sonar-pro", (3.00, 15.00)),
        ];
        for (model, pair) in expected {
            let p = price_for_model(model).unwrap();
            assert_eq!((p.input_per_1m, p.output_per_1m), pair, "{model}");
        }
    }

    #[test]
    fn longest_prefix_wins_gpt4o_vs_mini() {
        // "gpt-4o-mini" must hit its own entry, not the shorter "gpt-4o".
        let mini = price_for_model("gpt-4o-mini").unwrap();
        assert_eq!((mini.input_per_1m, mini.output_per_1m), (0.15, 0.60));
        // A dated snapshot of the mini model still resolves to mini.
        let mini = price_for_model("gpt-4o-mini-2024-07-18").unwrap();
        assert_eq!(mini.input_per_1m, 0.15);
        // While a dated base model resolves to the base entry.
        let base = price_for_model("gpt-4o-2024-08-06").unwrap();
        assert_eq!(base.input_per_1m, 2.50);
    }

    #[test]
    fn versioned_claude_matches_family_prefix() {
        let p = price_for_model("claude-sonnet-4-6").unwrap();
        assert_eq!((p.input_per_1m, p.output_per_1m), (3.00, 15.00));
        // "claude-haiku-4-5" has its own (longer) entry over "claude-haiku".
        let p = price_for_model("claude-haiku-4-5").unwrap();
        assert_eq!(p.input_per_1m, 1.00);
    }

    #[test]
    fn lookup_is_case_insensitive_and_strips_provider_prefix() {
        assert!(price_for_model("GPT-4o").is_some());
        assert!(price_for_model("  Claude-Sonnet-4 ").is_some());
        let p = price_for_model("anthropic/claude-sonnet-4").unwrap();
        assert_eq!(p.output_per_1m, 15.00);
    }

    #[test]
    fn unknown_model_is_none() {
        assert!(price_for_model("totally-unknown-model").is_none());
        assert!(price_for_model("").is_none());
        // Alphanumeric continuation is NOT a family match.
        assert!(price_for_model("gpt-4o2").is_none());
    }

    #[test]
    fn cost_math() {
        // Budget example with Sol's standard rate and a fractional Nano rate.
        let sol = estimate_cost_usd("gpt-5.6-sol", 100_000, 10_000).unwrap();
        assert!((sol - 0.80).abs() < 1e-12);
        let nano = estimate_cost_usd("mistral/mistral-5-0-nano", 100_000, 10_000).unwrap();
        assert!((nano - 0.0135).abs() < 1e-12);
        // 1M input + 1M output of gpt-4o = $2.50 + $10.00.
        assert_eq!(
            estimate_cost_usd("gpt-4o", 1_000_000, 1_000_000),
            Some(12.5)
        );
        // 100k in / 50k out of gpt-4o-mini = 0.1*0.15 + 0.05*0.60 = 0.045.
        let cost = estimate_cost_usd("gpt-4o-mini", 100_000, 50_000).unwrap();
        assert!((cost - 0.045).abs() < 1e-12);
        assert_eq!(estimate_cost_usd("gpt-4o", 0, 0), Some(0.0));
        assert_eq!(estimate_cost_usd("no-such-model", 1_000, 1_000), None);
    }

    // The merge logic is tested with an injected JSON string rather than the
    // real env var: the table behind `price_for_model` is a process-wide
    // OnceLock, so mutating the env in a parallel test run would be racy.
    #[test]
    fn override_json_merges_over_defaults() {
        let json = r#"{
            "gpt-4o": {"input_per_1m": 1.0, "output_per_1m": 2.0},
            "My-Custom-Model": {"input_per_1m": 5.0, "output_per_1m": 6.0}
        }"#;
        let table = build_table(Some(json));
        // Existing entry replaced.
        let p = lookup(&table, "gpt-4o").unwrap();
        assert_eq!((p.input_per_1m, p.output_per_1m), (1.0, 2.0));
        // New entry added, key lowercased.
        let p = lookup(&table, &normalize("my-custom-model-v2")).unwrap();
        assert_eq!((p.input_per_1m, p.output_per_1m), (5.0, 6.0));
        // Untouched defaults survive the merge.
        assert_eq!(lookup(&table, "gpt-4o-mini").unwrap().input_per_1m, 0.15);
    }

    #[test]
    fn invalid_override_json_falls_back_to_defaults() {
        let table = build_table(Some("not json at all"));
        assert_eq!(table.len(), DEFAULT_PRICES.len());
        assert_eq!(lookup(&table, "gpt-4o").unwrap().input_per_1m, 2.50);
    }

    #[test]
    fn invalid_override_prices_do_not_poison_cost_estimates() {
        let table = build_table(Some(
            r#"{
                "gpt-4o": {"input_per_1m": -1.0, "output_per_1m": 2.0},
                "free-model": {"input_per_1m": 0.0, "output_per_1m": 0.0}
            }"#,
        ));
        assert_eq!(lookup(&table, "gpt-4o").unwrap().input_per_1m, 2.50);
        assert!(lookup(&table, "free-model").is_some());
        assert_eq!(estimate_cost_usd("gpt-4o", -1, 0), None);
        assert_eq!(estimate_cost_usd("gpt-4o", 0, -1), None);
    }

    #[test]
    fn no_override_yields_defaults() {
        let table = build_table(None);
        assert_eq!(table.len(), DEFAULT_PRICES.len());
    }
}
