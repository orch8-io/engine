use super::*;
use orch8_types::context::ExecutionContext;
use serde_json::json;

fn ctx() -> ExecutionContext {
    ExecutionContext {
        data: json!({"user": {"name": "Alice", "age": 30}, "count": 5, "active": true}),
        config: json!({"limit": 100}),
        ..Default::default()
    }
}

fn outputs() -> serde_json::Value {
    json!({"step_1": {"result": "ok", "count": 42}})
}

/// T1-GAP-271: ids above 2^53 differ only beyond f64 precision.
fn big_ids() -> ExecutionContext {
    ExecutionContext {
        data: json!({
            "a": 9_007_199_254_740_993_u64,
            "b": 9_007_199_254_740_992_u64,
            "ids": [9_007_199_254_740_992_u64],
            "neg": -1,
            "max": u64::MAX,
        }),
        ..Default::default()
    }
}

#[test]
fn integers_above_2_pow_53_are_not_equal_when_they_differ() {
    let ctx = big_ids();

    let verdicts = [
        evaluate("a == b", &ctx, &json!({})),
        evaluate("a != b", &ctx, &json!({})),
        evaluate("a in ids", &ctx, &json!({})),
    ];

    assert_eq!(verdicts, [json!(false), json!(true), json!(false)]);
}

#[test]
fn integers_above_2_pow_53_order_exactly() {
    let ctx = big_ids();

    let verdicts = [
        evaluate("a > b", &ctx, &json!({})),
        evaluate("b < a", &ctx, &json!({})),
        evaluate("neg < max", &ctx, &json!({})),
    ];

    assert_eq!(verdicts, [json!(true), json!(true), json!(true)]);
}

#[test]
fn integer_and_float_with_the_same_value_stay_equal() {
    let ctx = ExecutionContext {
        data: json!({"i": 5, "f": 5.0}),
        ..Default::default()
    };

    assert_eq!(evaluate("i == f", &ctx, &json!({})), json!(true));
}

#[test]
fn eval_path() {
    assert_eq!(
        evaluate("context.data.user.name", &ctx(), &outputs()),
        json!("Alice")
    );
    assert_eq!(evaluate("context.data.count", &ctx(), &outputs()), json!(5));
}

#[test]
fn eval_bare_path() {
    assert_eq!(evaluate("user.name", &ctx(), &outputs()), json!("Alice"));
    assert_eq!(evaluate("count", &ctx(), &outputs()), json!(5));
}

#[test]
fn eval_outputs_path() {
    assert_eq!(
        evaluate("outputs.step_1.count", &ctx(), &outputs()),
        json!(42)
    );
}

#[test]
fn eval_equality() {
    assert_eq!(
        evaluate("context.data.count == 5", &ctx(), &outputs()),
        json!(true)
    );
    assert_eq!(
        evaluate("context.data.count != 5", &ctx(), &outputs()),
        json!(false)
    );
    assert_eq!(
        evaluate("context.data.user.name == \"Alice\"", &ctx(), &outputs()),
        json!(true)
    );
}

#[test]
fn eval_comparison() {
    assert_eq!(
        evaluate("context.data.count > 3", &ctx(), &outputs()),
        json!(true)
    );
    assert_eq!(
        evaluate("context.data.count < 3", &ctx(), &outputs()),
        json!(false)
    );
    assert_eq!(
        evaluate("context.data.count >= 5", &ctx(), &outputs()),
        json!(true)
    );
    assert_eq!(
        evaluate("context.data.count <= 5", &ctx(), &outputs()),
        json!(true)
    );
}

#[test]
fn eval_arithmetic() {
    assert_eq!(
        evaluate("context.data.count + 10", &ctx(), &outputs()),
        json!(15.0)
    );
    assert_eq!(
        evaluate("context.data.count * 2", &ctx(), &outputs()),
        json!(10.0)
    );
    assert_eq!(
        evaluate("outputs.step_1.count - 2", &ctx(), &outputs()),
        json!(40.0)
    );
    assert_eq!(evaluate("10 / 3", &ctx(), &outputs()), json!(10.0 / 3.0));
}

#[test]
fn eval_logical() {
    assert_eq!(
        evaluate(
            "context.data.active && context.data.count > 3",
            &ctx(),
            &outputs()
        ),
        json!(true)
    );
    assert_eq!(
        evaluate(
            "context.data.active && context.data.count > 10",
            &ctx(),
            &outputs()
        ),
        json!(false)
    );
    assert_eq!(
        evaluate("false || context.data.active", &ctx(), &outputs()),
        json!(true)
    );
}

#[test]
fn eval_not() {
    assert_eq!(evaluate("!false", &ctx(), &outputs()), json!(true));
    assert_eq!(
        evaluate("!context.data.active", &ctx(), &outputs()),
        json!(false)
    );
}

#[test]
fn eval_string_concat() {
    assert_eq!(
        evaluate("\"hello\" + \" world\"", &ctx(), &outputs()),
        json!("hello world")
    );
}

#[test]
fn eval_parentheses() {
    assert_eq!(evaluate("(2 + 3) * 4", &ctx(), &outputs()), json!(20.0));
}

#[test]
fn eval_literals() {
    assert_eq!(evaluate("42", &ctx(), &outputs()), json!(42.0));
    assert_eq!(evaluate("true", &ctx(), &outputs()), json!(true));
    assert_eq!(evaluate("null", &ctx(), &outputs()), json!(null));
    assert_eq!(evaluate("\"hello\"", &ctx(), &outputs()), json!("hello"));
}

#[test]
fn eval_missing_path() {
    assert_eq!(
        evaluate("context.data.nonexistent", &ctx(), &outputs()),
        json!(null)
    );
}

#[test]
fn is_truthy_values() {
    assert!(is_truthy(&json!(true)));
    assert!(is_truthy(&json!(1)));
    assert!(is_truthy(&json!("hello")));
    assert!(!is_truthy(&json!(null)));
    assert!(!is_truthy(&json!(false)));
    assert!(!is_truthy(&json!(0)));
    assert!(!is_truthy(&json!("")));
}

#[test]
fn eval_deeply_nested_path() {
    let ctx = ExecutionContext {
        data: json!({"a": {"b": {"c": {"d": "found"}}}}),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(
        evaluate("context.data.a.b.c.d", &ctx, &json!({})),
        json!("found")
    );
}

#[test]
fn eval_string_literal() {
    assert_eq!(evaluate("\"hello\"", &ctx(), &outputs()), json!("hello"));
}

#[test]
fn eval_number_literal() {
    assert_eq!(evaluate("42", &ctx(), &outputs()), json!(42.0));
}

#[test]
fn eval_bool_literal_true() {
    assert_eq!(evaluate("true", &ctx(), &outputs()), json!(true));
}

#[test]
fn eval_null_literal() {
    assert_eq!(evaluate("null", &ctx(), &outputs()), json!(null));
}

#[test]
fn eval_logical_and_false() {
    assert_eq!(evaluate("true && false", &ctx(), &outputs()), json!(false));
}

#[test]
fn eval_logical_or_true() {
    assert_eq!(evaluate("false || true", &ctx(), &outputs()), json!(true));
}

#[test]
fn eval_arithmetic_add_literal() {
    assert_eq!(evaluate("3 + 4", &ctx(), &outputs()), json!(7.0));
}

#[test]
fn eval_arithmetic_sub_literal() {
    assert_eq!(evaluate("10 - 3", &ctx(), &outputs()), json!(7.0));
}

#[test]
fn eval_arithmetic_mul_literal() {
    assert_eq!(evaluate("3 * 4", &ctx(), &outputs()), json!(12.0));
}

#[test]
fn eval_operator_precedence() {
    assert_eq!(evaluate("2 + 3 * 4", &ctx(), &outputs()), json!(14.0));
}

#[test]
fn eval_string_equality() {
    assert_eq!(
        evaluate("\"abc\" == \"abc\"", &ctx(), &outputs()),
        json!(true)
    );
}

#[test]
fn eval_empty_expression_returns_null() {
    assert_eq!(evaluate("", &ctx(), &outputs()), json!(null));
}

// --- Tokenizer edge cases ---

#[test]
fn eval_single_quote_string() {
    assert_eq!(evaluate("'hello'", &ctx(), &outputs()), json!("hello"));
}

#[test]
fn eval_whitespace_only_returns_null() {
    assert_eq!(evaluate("   ", &ctx(), &outputs()), json!(null));
}

#[test]
fn eval_unterminated_string_still_parses() {
    // Unterminated string should capture up to end.
    let result = evaluate("\"hello", &ctx(), &outputs());
    assert_eq!(result, json!("hello"));
}

#[test]
fn eval_number_with_decimal() {
    #[allow(clippy::approx_constant)]
    let expected = json!(3.14);
    assert_eq!(evaluate("3.14", &ctx(), &outputs()), expected);
}

#[test]
fn eval_number_with_two_dots_stops_at_second() {
    // "1.2.3" should tokenize as 1.2, then path "3"
    let result = evaluate("1.2", &ctx(), &outputs());
    assert_eq!(result, json!(1.2));
}

// --- Parser edge cases ---

#[test]
fn eval_division_by_zero_returns_null() {
    assert_eq!(evaluate("10 / 0", &ctx(), &outputs()), json!(null));
}

#[test]
fn eval_nested_parentheses() {
    assert_eq!(evaluate("((2 + 3))", &ctx(), &outputs()), json!(5.0));
}

#[test]
fn eval_chained_comparisons_left_associative() {
    // "5 > 3" evaluates first to true, then "true > 1" which is not comparable
    // so the comparison part doesn't chain — just "5 > 3" → true
    assert_eq!(evaluate("5 > 3", &ctx(), &outputs()), json!(true));
}

#[test]
fn eval_not_not_double_negation() {
    assert_eq!(evaluate("!!true", &ctx(), &outputs()), json!(true));
    assert_eq!(evaluate("!!false", &ctx(), &outputs()), json!(false));
}

#[test]
fn eval_not_null_is_true() {
    assert_eq!(evaluate("!null", &ctx(), &outputs()), json!(true));
}

#[test]
fn eval_not_zero_is_true() {
    assert_eq!(evaluate("!0", &ctx(), &outputs()), json!(true));
}

#[test]
fn eval_not_nonzero_is_false() {
    assert_eq!(evaluate("!1", &ctx(), &outputs()), json!(false));
}

// --- Path resolution ---

#[test]
fn eval_config_path() {
    assert_eq!(
        evaluate("context.config.limit", &ctx(), &outputs()),
        json!(100)
    );
}

#[test]
fn eval_invalid_context_section_returns_null() {
    assert_eq!(
        evaluate("context.unknown.field", &ctx(), &outputs()),
        json!(null)
    );
}

#[test]
fn eval_context_data_array_index() {
    let ctx = ExecutionContext {
        data: json!({"items": [10, 20, 30]}),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(evaluate("items.1", &ctx, &json!({})), json!(20));
}

#[test]
fn eval_context_data_array_out_of_bounds() {
    let ctx = ExecutionContext {
        data: json!({"items": [10]}),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(evaluate("items.5", &ctx, &json!({})), json!(null));
}

#[test]
fn eval_path_through_non_object_returns_null() {
    let ctx = ExecutionContext {
        data: json!({"x": 42}),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(evaluate("x.nested", &ctx, &json!({})), json!(null));
}

// --- Arithmetic edge cases ---

#[test]
fn eval_string_plus_string_concatenates() {
    assert_eq!(
        evaluate("\"foo\" + \"bar\"", &ctx(), &outputs()),
        json!("foobar")
    );
}

#[test]
fn eval_null_arithmetic_returns_null() {
    assert_eq!(evaluate("null + 1", &ctx(), &outputs()), json!(null));
    assert_eq!(evaluate("null - 1", &ctx(), &outputs()), json!(null));
    assert_eq!(evaluate("null * 1", &ctx(), &outputs()), json!(null));
    assert_eq!(evaluate("null / 1", &ctx(), &outputs()), json!(null));
}

#[test]
fn eval_bool_to_number_coercion() {
    assert_eq!(evaluate("true + 1", &ctx(), &outputs()), json!(2.0));
    assert_eq!(evaluate("false + 1", &ctx(), &outputs()), json!(1.0));
}

#[test]
fn eval_string_to_number_coercion_in_arithmetic() {
    // String "3" should coerce to 3.0 in numeric context.
    let ctx = ExecutionContext {
        data: json!({"val": "3"}),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(evaluate("val + 2", &ctx, &json!({})), json!(5.0));
}

// --- Comparison edge cases ---

#[test]
fn eval_string_comparison() {
    assert_eq!(
        evaluate("\"abc\" > \"aaa\"", &ctx(), &outputs()),
        json!(true)
    );
    assert_eq!(
        evaluate("\"abc\" < \"abd\"", &ctx(), &outputs()),
        json!(true)
    );
}

#[test]
fn eval_incompatible_comparison_returns_false() {
    // Number vs string comparison should return false (None ordering).
    assert_eq!(evaluate("42 > \"hello\"", &ctx(), &outputs()), json!(false));
}

#[test]
fn eval_null_equality() {
    assert_eq!(evaluate("null == null", &ctx(), &outputs()), json!(true));
    assert_eq!(evaluate("null != null", &ctx(), &outputs()), json!(false));
}

// --- is_truthy edge cases ---

#[test]
fn is_truthy_empty_object_is_truthy() {
    assert!(is_truthy(&json!({})));
}

#[test]
fn is_truthy_negative_number_is_truthy() {
    assert!(is_truthy(&json!(-1)));
}

#[test]
fn is_truthy_float_zero_is_falsy() {
    assert!(!is_truthy(&json!(0.0)));
}

#[test]
fn is_truthy_whitespace_string_is_truthy() {
    assert!(is_truthy(&json!(" ")));
}

#[test]
fn condition_evaluation() {
    assert!(evaluate_condition(
        "context.data.active",
        &ctx(),
        &outputs()
    ));
    assert!(evaluate_condition(
        "context.data.count > 3",
        &ctx(),
        &outputs()
    ));
    assert!(!evaluate_condition(
        "context.data.count > 10",
        &ctx(),
        &outputs()
    ));
}

#[test]
fn template_braces_stripped_from_condition() {
    assert!(evaluate_condition(
        "{{ context.data.active }}",
        &ctx(),
        &outputs()
    ));
    assert!(evaluate_condition(
        "{{ context.data.count > 3 }}",
        &ctx(),
        &outputs()
    ));
    assert!(!evaluate_condition(
        "{{ context.data.count > 10 }}",
        &ctx(),
        &outputs()
    ));
}

#[test]
fn strip_template_braces_edge_cases() {
    assert_eq!(strip_template_braces("hello"), "hello");
    assert_eq!(strip_template_braces("{{ x }}"), "x");
    assert_eq!(strip_template_braces("{{x}}"), "x");
    assert_eq!(strip_template_braces("{{ x + 1 }}"), "x + 1");
    assert_eq!(strip_template_braces("{x}"), "{x}");
    assert_eq!(strip_template_braces("{{ x"), "{{ x");
}

#[test]
fn try_evaluate_valid_expression_returns_ok() {
    let result = try_evaluate("context.data.count + 1", &ctx(), &outputs());
    assert!(result.is_ok());
    assert_eq!(result.unwrap(), json!(6.0));
}

#[test]
fn try_evaluate_empty_returns_null() {
    let result = try_evaluate("", &ctx(), &outputs());
    assert_eq!(result.unwrap(), json!(null));
}

#[test]
fn try_evaluate_error_includes_position() {
    // "5 5" — the second 5 is unconsumed
    let result = try_evaluate("5 5", &ctx(), &outputs());
    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(err.message.contains("unexpected token"));
    assert_eq!(err.position, 1);
}

#[test]
fn try_evaluate_error_display_includes_expr() {
    let result = try_evaluate("5 5", &ctx(), &outputs());
    let err = result.unwrap_err();
    let display = err.to_string();
    assert!(display.contains("position 1"), "got: {display}");
    assert!(display.contains("5 5"), "got: {display}");
}

#[test]
fn strict_evaluation_rejects_missing_comparison_operand() {
    let error = try_evaluate("context.data.x == ", &ctx(), &outputs()).unwrap_err();
    assert!(error.message.contains("expected an expression operand"));
    assert!(error.message.contains("end of input"));
}

#[test]
fn lenient_condition_is_false_for_missing_operand() {
    assert!(!evaluate_condition(
        "context.data.x == ",
        &ctx(),
        &outputs()
    ));
}

// ------------------------------------------------------------------
// tokenize_cached
// ------------------------------------------------------------------

#[test]
fn tokenize_cached_returns_same_tokens_as_tokenize() {
    let inputs = [
        "context.data.user.name",
        "1 + 2 * 3",
        "'hello' + ' ' + 'world'",
        "true && false || !true",
        "context.data.age >= 18",
        "",
    ];
    for input in inputs {
        let direct: Vec<Token> = tokenize(input);
        let cached = tokenize_cached(input);
        assert_eq!(&direct[..], &cached[..], "mismatch for input: {input:?}");
    }
}

#[test]
fn tokenize_cached_returns_arc_clone_on_cache_hit() {
    let expr = "context.data.x == 42";
    let first = tokenize_cached(expr);
    let second = tokenize_cached(expr);
    assert!(
        Arc::ptr_eq(&first, &second),
        "second call should return the same Arc (cache hit)"
    );
}

#[test]
fn tokenize_cached_distinct_inputs_produce_distinct_entries() {
    let a = tokenize_cached("1 + 2");
    let b = tokenize_cached("3 + 4");
    assert!(!Arc::ptr_eq(&a, &b));
    assert_ne!(&a[..], &b[..]);
}

// --- steps alias ---

#[test]
fn eval_steps_alias() {
    assert_eq!(
        evaluate("steps.step_1.count", &ctx(), &outputs()),
        json!(42)
    );
}

#[test]
fn eval_steps_alias_comparison() {
    assert_eq!(
        evaluate("steps.step_1.count == 42", &ctx(), &outputs()),
        json!(true)
    );
}

// --- in operator ---

#[test]
fn eval_in_array_literal_found() {
    assert_eq!(
        evaluate("'strong' in ['strong', 'moderate']", &ctx(), &outputs()),
        json!(true)
    );
}

#[test]
fn eval_in_array_literal_not_found() {
    assert_eq!(
        evaluate("'weak' in ['strong', 'moderate']", &ctx(), &outputs()),
        json!(false)
    );
}

#[test]
fn eval_in_number_array() {
    assert_eq!(
        evaluate("5 in [1, 2, 3, 5, 8]", &ctx(), &outputs()),
        json!(true)
    );
}

#[test]
fn eval_in_with_path() {
    let ctx = ExecutionContext {
        data: json!({"level": "moderate"}),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(
        evaluate("level in ['strong', 'moderate']", &ctx, &json!({})),
        json!(true)
    );
}

#[test]
fn eval_in_empty_array() {
    assert_eq!(evaluate("'x' in []", &ctx(), &outputs()), json!(false));
}

// --- ternary operator ---

#[test]
fn eval_ternary_true() {
    assert_eq!(
        evaluate("true ? 'yes' : 'no'", &ctx(), &outputs()),
        json!("yes")
    );
}

#[test]
fn eval_ternary_false() {
    assert_eq!(
        evaluate("false ? 'yes' : 'no'", &ctx(), &outputs()),
        json!("no")
    );
}

#[test]
fn eval_ternary_with_expression() {
    assert_eq!(
        evaluate(
            "context.data.count > 3 ? 'big' : 'small'",
            &ctx(),
            &outputs()
        ),
        json!("big")
    );
}

#[test]
fn eval_ternary_with_numbers() {
    assert_eq!(evaluate("true ? 1 : 0", &ctx(), &outputs()), json!(1.0));
}

#[test]
fn ternary_missing_colon_is_parse_error() {
    // `cond ? then` without `: else` must not be silently accepted.
    let err = try_evaluate("true ? 1", &ctx(), &outputs()).unwrap_err();
    assert!(
        err.message.contains("missing the ':'"),
        "got: {}",
        err.message
    );
    assert!(evaluate_condition_strict("true ? 1", &ctx(), &outputs()).is_err());
    // The lenient path keeps its swallow-to-null behavior.
    assert_eq!(evaluate("true ? 1", &ctx(), &outputs()), json!(null));
}

#[test]
fn over_deep_nesting_is_parse_error_not_null() {
    // Each paren level costs 8 depth increments, so 9 levels overflow the
    // 64-deep budget. try_evaluate must surface this instead of Ok(null).
    let expr = "(((((((((1)))))))))";
    let err = try_evaluate(expr, &ctx(), &outputs()).unwrap_err();
    assert!(
        err.message.contains("maximum parse depth"),
        "got: {}",
        err.message
    );
    assert!(evaluate_condition_strict(expr, &ctx(), &outputs()).is_err());
    // The lenient path keeps its swallow-to-null behavior.
    assert_eq!(evaluate(expr, &ctx(), &outputs()), json!(null));
    // Nesting within the budget still parses fine.
    assert_eq!(
        try_evaluate("((((((1))))))", &ctx(), &outputs()).unwrap(),
        json!(1.0)
    );
}

// --- abs() function ---

#[test]
fn eval_abs_positive() {
    assert_eq!(evaluate("abs(5)", &ctx(), &outputs()), json!(5.0));
}

#[test]
fn eval_abs_negative() {
    assert_eq!(evaluate("abs(-5)", &ctx(), &outputs()), json!(5.0));
}

#[test]
fn eval_abs_expression() {
    assert_eq!(evaluate("abs(3 - 10)", &ctx(), &outputs()), json!(7.0));
}

#[test]
fn eval_abs_null_returns_null() {
    assert_eq!(evaluate("abs(null)", &ctx(), &outputs()), json!(null));
}

// --- len() function ---

#[test]
fn eval_len_array() {
    let ctx = ExecutionContext {
        data: json!({"items": [1, 2, 3]}),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(evaluate("len(items)", &ctx, &json!({})), json!(3));
}

#[test]
fn eval_len_string() {
    assert_eq!(evaluate("len('hello')", &ctx(), &outputs()), json!(5));
}

#[test]
fn eval_len_empty_array() {
    let ctx = ExecutionContext {
        data: json!({"items": []}),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(evaluate("len(items)", &ctx, &json!({})), json!(0));
}

// --- json() function ---

#[test]
fn eval_json_object() {
    let outputs = json!({"step_1": {"data": {"x": 1}}});
    assert_eq!(
        evaluate("json(steps.step_1.data)", &ctx(), &outputs),
        json!("{\"x\":1}")
    );
}

// --- array literals ---

#[test]
fn eval_array_literal() {
    let result = evaluate("[1, 2, 3]", &ctx(), &outputs());
    assert_eq!(result, json!([1.0, 2.0, 3.0]));
}

#[test]
fn eval_array_literal_strings() {
    let result = evaluate("['a', 'b', 'c']", &ctx(), &outputs());
    assert_eq!(result, json!(["a", "b", "c"]));
}

#[test]
fn eval_array_literal_empty() {
    let result = evaluate("[]", &ctx(), &outputs());
    assert_eq!(result, json!([]));
}

#[test]
fn eval_array_literal_mixed() {
    let result = evaluate("[1, 'two', true, null]", &ctx(), &outputs());
    assert_eq!(result, json!([1.0, "two", true, null]));
}

// --- input path ---

#[test]
fn eval_input_path() {
    let ctx = ExecutionContext {
        data: json!({"input": {"question": "Will X?", "price": 0.65}}),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(
        evaluate("input.question", &ctx, &json!({})),
        json!("Will X?")
    );
    assert_eq!(evaluate("input.price > 0.5", &ctx, &json!({})), json!(true));
}

// --- instance_id ---

#[test]
fn eval_instance_id() {
    let ctx = ExecutionContext {
        data: json!({}),
        config: json!({}),
        runtime: orch8_types::context::RuntimeContext {
            instance_id: Some("inst-42".to_string()),
            ..Default::default()
        },
        ..Default::default()
    };
    assert_eq!(evaluate("instance_id", &ctx, &json!({})), json!("inst-42"));
}

// --- combined expressions ---

#[test]
fn eval_combined_in_and_ternary() {
    let ctx = ExecutionContext {
        data: json!({"level": "strong"}),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(
        evaluate(
            "level in ['strong', 'moderate'] ? 'bet' : 'skip'",
            &ctx,
            &json!({})
        ),
        json!("bet")
    );
}

#[test]
fn eval_abs_with_steps() {
    let outputs = json!({"calc": {"estimate": 0.7}, "price": {"value": 0.5}});
    let result = evaluate(
        "abs(steps.calc.estimate - steps.price.value) * 100",
        &ctx(),
        &outputs,
    );
    let v = result.as_f64().unwrap();
    assert!((v - 20.0).abs() < 0.001, "expected ~20.0, got {v}");
}

#[test]
fn injected_expression_runtime_supplies_time_randomness_and_uuid() {
    struct FixedRuntime;
    impl ExpressionRuntime for FixedRuntime {
        fn now(&self) -> chrono::DateTime<chrono::Utc> {
            chrono::DateTime::UNIX_EPOCH
        }
        fn random_u64(&self) -> u64 {
            57
        }
        fn uuid(&self) -> uuid::Uuid {
            uuid::Uuid::nil()
        }
    }

    let result = evaluate_with(
        "[now(), random(10,20), uuid()]",
        &ctx(),
        &outputs(),
        &FixedRuntime,
    );
    assert_eq!(
        result,
        serde_json::json!([
            "1970-01-01T00:00:00+00:00",
            17,
            "00000000-0000-0000-0000-000000000000"
        ])
    );
}

// --- now() ---

#[test]
fn eval_now_returns_rfc3339() {
    let result = evaluate("now()", &ctx(), &outputs());
    let s = result.as_str().unwrap();
    assert!(
        chrono::DateTime::parse_from_rfc3339(s).is_ok(),
        "invalid rfc3339: {s}"
    );
}

// --- uuid() ---

#[test]
fn eval_uuid_returns_valid_uuid() {
    let result = evaluate("uuid()", &ctx(), &outputs());
    let s = result.as_str().unwrap();
    assert!(uuid::Uuid::parse_str(s).is_ok(), "invalid uuid: {s}");
}

// --- random() ---

#[test]
fn eval_random_in_range() {
    let result = evaluate("random(1, 10)", &ctx(), &outputs());
    let n = result.as_i64().unwrap_or(-1);
    assert!((1..10).contains(&n), "expected 1..10, got {n}");
}

#[test]
fn eval_random_extreme_bounds_does_not_panic() {
    // `i64::MAX - i64::MIN` overflows i64; the evaluator must not crash the
    // worker when an attacker supplies extreme bounds via context data.
    let result = evaluate(
        "random(-9000000000000000000, 9000000000000000000)",
        &ctx(),
        &outputs(),
    );
    let n = result.as_i64().expect("random must return an integer");
    assert!(
        (-9_000_000_000_000_000_000..9_000_000_000_000_000_000).contains(&n),
        "result {n} out of requested range"
    );
}

// --- format_date() ---

#[test]
fn eval_format_date() {
    let result = evaluate(
        "format_date('2026-01-15T10:30:00+00:00', '%Y-%m-%d')",
        &ctx(),
        &outputs(),
    );
    assert_eq!(result, json!("2026-01-15"));
}

/// Regression: an invalid strftime spec made `to_string()` panic (the
/// `Display` impl returns `fmt::Error`). It must evaluate to `null`, and
/// linting such an expression must not panic either.
#[test]
fn eval_format_date_invalid_spec_is_null_not_panic() {
    let expr = "format_date('2026-01-15T10:30:00+00:00', '%Q')";
    assert_eq!(evaluate(expr, &ctx(), &outputs()), json!(null));
    assert!(try_evaluate(expr, &ctx(), &outputs()).is_ok());
}

#[test]
fn eval_len_counts_chars_not_bytes() {
    assert_eq!(evaluate("len('héllo')", &ctx(), &outputs()), json!(5));
    assert_eq!(evaluate("len('日本')", &ctx(), &outputs()), json!(2));
}

// --- day_of_week() ---

#[test]
fn eval_day_of_week() {
    // 2026-01-15 is a Thursday (3 = Thu, 0-indexed from Monday)
    let result = evaluate(
        "day_of_week('2026-01-15T10:00:00+00:00')",
        &ctx(),
        &outputs(),
    );
    assert_eq!(result, json!(3));
}

// --- keys() ---

#[test]
fn eval_keys() {
    let ctx = ExecutionContext {
        data: json!({"obj": {"a": 1, "b": 2}}),
        config: json!({}),
        ..Default::default()
    };
    let result = evaluate("keys(obj)", &ctx, &json!({}));
    let arr = result.as_array().unwrap();
    assert_eq!(arr.len(), 2);
    assert!(arr.contains(&json!("a")));
    assert!(arr.contains(&json!("b")));
}

// --- values() ---

#[test]
fn eval_values() {
    let ctx = ExecutionContext {
        data: json!({"obj": {"a": 1, "b": 2}}),
        config: json!({}),
        ..Default::default()
    };
    let result = evaluate("values(obj)", &ctx, &json!({}));
    let arr = result.as_array().unwrap();
    assert_eq!(arr.len(), 2);
}

// --- contains() ---

#[test]
fn eval_contains_array() {
    let ctx = ExecutionContext {
        data: json!({"tags": ["vip", "new"]}),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(
        evaluate("contains(tags, 'vip')", &ctx, &json!({})),
        json!(true)
    );
    assert_eq!(
        evaluate("contains(tags, 'old')", &ctx, &json!({})),
        json!(false)
    );
}

#[test]
fn eval_contains_string() {
    let ctx = ExecutionContext {
        data: json!({"msg": "hello world"}),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(
        evaluate("contains(msg, 'world')", &ctx, &json!({})),
        json!(true)
    );
    assert_eq!(
        evaluate("contains(msg, 'xyz')", &ctx, &json!({})),
        json!(false)
    );
}

// --- starts_with() ---

#[test]
fn eval_starts_with() {
    let ctx = ExecutionContext {
        data: json!({"url": "https://example.com"}),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(
        evaluate("starts_with(url, 'https')", &ctx, &json!({})),
        json!(true)
    );
    assert_eq!(
        evaluate("starts_with(url, 'http://')", &ctx, &json!({})),
        json!(false)
    );
}

// --- ends_with() ---

#[test]
fn eval_ends_with() {
    let ctx = ExecutionContext {
        data: json!({"file": "report.pdf"}),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(
        evaluate("ends_with(file, '.pdf')", &ctx, &json!({})),
        json!(true)
    );
    assert_eq!(
        evaluate("ends_with(file, '.csv')", &ctx, &json!({})),
        json!(false)
    );
}

// --- sum() ---

#[test]
fn eval_sum() {
    let ctx = ExecutionContext {
        data: json!({"nums": [1, 2, 3, 4]}),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(evaluate("sum(nums)", &ctx, &json!({})), json!(10.0));
}

#[test]
fn eval_sum_empty() {
    let ctx = ExecutionContext {
        data: json!({"nums": []}),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(evaluate("sum(nums)", &ctx, &json!({})), json!(0.0));
}

// --- avg() ---

#[test]
fn eval_avg() {
    let ctx = ExecutionContext {
        data: json!({"nums": [10, 20, 30]}),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(evaluate("avg(nums)", &ctx, &json!({})), json!(20.0));
}

#[test]
fn eval_avg_empty() {
    let ctx = ExecutionContext {
        data: json!({"nums": []}),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(evaluate("avg(nums)", &ctx, &json!({})), json!(null));
}

// --- min() / max() ---

#[test]
fn eval_min_max() {
    let ctx = ExecutionContext {
        data: json!({"nums": [5, 2, 8, 1, 9]}),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(evaluate("min(nums)", &ctx, &json!({})), json!(1.0));
    assert_eq!(evaluate("max(nums)", &ctx, &json!({})), json!(9.0));
}

// --- first() / last() ---

#[test]
fn eval_first_last() {
    let ctx = ExecutionContext {
        data: json!({"items": ["a", "b", "c"]}),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(evaluate("first(items)", &ctx, &json!({})), json!("a"));
    assert_eq!(evaluate("last(items)", &ctx, &json!({})), json!("c"));
}

#[test]
fn eval_first_empty() {
    let ctx = ExecutionContext {
        data: json!({"items": []}),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(evaluate("first(items)", &ctx, &json!({})), json!(null));
}

// --- slice() ---

#[test]
fn eval_slice() {
    let ctx = ExecutionContext {
        data: json!({"items": [10, 20, 30, 40, 50]}),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(
        evaluate("slice(items, 1, 3)", &ctx, &json!({})),
        json!([20, 30])
    );
}

#[test]
fn eval_slice_no_end() {
    let ctx = ExecutionContext {
        data: json!({"items": [10, 20, 30]}),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(
        evaluate("slice(items, 1)", &ctx, &json!({})),
        json!([20, 30])
    );
}

#[test]
fn eval_slice_start_after_end_is_empty_not_panic() {
    // start > end previously produced `a[start..end]` with start > end,
    // which panics. It must now yield an empty array.
    let ctx = ExecutionContext {
        data: json!({"items": [10, 20, 30]}),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(evaluate("slice(items, 5, 2)", &ctx, &json!({})), json!([]));
    // start beyond the array is also empty, never a panic.
    assert_eq!(
        evaluate("slice(items, 99, 100)", &ctx, &json!({})),
        json!([])
    );
}

// --- sort() ---

#[test]
fn eval_sort_asc() {
    let ctx = ExecutionContext {
        data: json!({"nums": [3, 1, 2]}),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(evaluate("sort(nums)", &ctx, &json!({})), json!([1, 2, 3]));
}

#[test]
fn eval_sort_desc() {
    let ctx = ExecutionContext {
        data: json!({"nums": [3, 1, 2]}),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(
        evaluate("sort(nums, 'desc')", &ctx, &json!({})),
        json!([3, 2, 1])
    );
}

#[test]
fn eval_sort_mixed_types_does_not_panic() {
    // Regression: the old comparator collapsed `json_cmp`'s `None`
    // (mixed types) to `Equal`, violating transitivity (1 < 2, 2 == "x",
    // 1 == "x") — Rust's sort detects the broken total order and panics.
    // The comparator now orders by type rank first (null < bool < number
    // < string < array < object), so a workflow-authored mixed array
    // sorts deterministically instead of panicking the engine thread.
    let ctx = ExecutionContext {
        data: json!({"mixed": ["x", 2, 1, true, null, [1], {"a": 1}, "a"]}),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(
        evaluate("sort(mixed)", &ctx, &json!({})),
        json!([null, true, 1, 2, "a", "x", [1], {"a": 1}])
    );
    // desc reverses the total order.
    assert_eq!(
        evaluate("sort(mixed, 'desc')", &ctx, &json!({})),
        json!([{"a": 1}, [1], "x", "a", 2, 1, true, null])
    );
}

// --- unique() ---

#[test]
fn eval_unique() {
    let ctx = ExecutionContext {
        data: json!({"items": ["a", "b", "a", "c", "b"]}),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(
        evaluate("unique(items)", &ctx, &json!({})),
        json!(["a", "b", "c"])
    );
}

#[test]
fn eval_unique_preserves_first_seen_order_on_objects() {
    // The HashSet rewrite keys on canonical serialization; objects with the
    // same logical content must dedup, and first-seen order is preserved.
    let ctx = ExecutionContext {
        data: json!({"items": [{"a": 1}, {"a": 2}, {"a": 1}]}),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(
        evaluate("unique(items)", &ctx, &json!({})),
        json!([{"a": 1}, {"a": 2}])
    );
}

#[test]
fn array_fns_refuse_oversized_input() {
    // DoS guard: arrays larger than MAX_ARRAY_FN_ELEMENTS short-circuit to
    // null instead of doing O(n) / O(n log n) work on attacker-sized input.
    let big: Vec<u64> = (0..=(MAX_ARRAY_FN_ELEMENTS as u64)).collect();
    let ctx = ExecutionContext {
        data: json!({ "items": big }),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(evaluate("unique(items)", &ctx, &json!({})), json!(null));
    assert_eq!(evaluate("sort(items)", &ctx, &json!({})), json!(null));
    assert_eq!(evaluate("count(items, 1)", &ctx, &json!({})), json!(null));
    assert_eq!(evaluate("sum(items)", &ctx, &json!({})), json!(null));
    assert_eq!(evaluate("avg(items)", &ctx, &json!({})), json!(null));
    assert_eq!(evaluate("min(items)", &ctx, &json!({})), json!(null));
    assert_eq!(evaluate("max(items)", &ctx, &json!({})), json!(null));
    assert_eq!(
        evaluate("slice(items, 0, 2)", &ctx, &json!({})),
        json!(null)
    );
}

#[test]
fn values_fn_refuses_oversized_input() {
    // Same DoS guard for `values`, which clones every value of an
    // attacker-controlled object.
    let big: serde_json::Map<String, serde_json::Value> = (0..=MAX_ARRAY_FN_ELEMENTS)
        .map(|i| (i.to_string(), json!(i)))
        .collect();
    let ctx = ExecutionContext {
        data: json!({ "obj": big }),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(evaluate("values(obj)", &ctx, &json!({})), json!(null));
}

#[test]
fn json_fn_refuses_oversized_output() {
    // Byte bound: serializing a value larger than MAX_JSON_FN_RESULT_BYTES
    // yields null instead of an unbounded string.
    let big = "x".repeat(MAX_JSON_FN_RESULT_BYTES + 1);
    let ctx = ExecutionContext {
        data: json!({ "s": big }),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(evaluate("json(s)", &ctx, &json!({})), json!(null));
    // At the boundary the serialization still succeeds.
    let ok = "x".repeat(1024);
    let ctx = ExecutionContext {
        data: json!({ "s": ok }),
        config: json!({}),
        ..Default::default()
    };
    let result = evaluate("json(s)", &ctx, &json!({}));
    assert!(result.as_str().is_some_and(|s| s.len() == 1026));
}

// --- count() ---

#[test]
fn eval_count() {
    let ctx = ExecutionContext {
        data: json!({"items": ["a", "b", "a", "c", "a"]}),
        config: json!({}),
        ..Default::default()
    };
    assert_eq!(evaluate("count(items, 'a')", &ctx, &json!({})), json!(3));
}

// --- change_pct() ---

#[test]
fn eval_change_pct() {
    assert_eq!(
        evaluate("change_pct(100, 150)", &ctx(), &outputs()),
        json!(50.0)
    );
    assert_eq!(
        evaluate("change_pct(200, 100)", &ctx(), &outputs()),
        json!(-50.0)
    );
}

#[test]
fn eval_change_pct_zero_old() {
    assert_eq!(
        evaluate("change_pct(0, 100)", &ctx(), &outputs()),
        json!(null)
    );
}

// --- clamp() ---

#[test]
fn eval_clamp() {
    assert_eq!(evaluate("clamp(5, 0, 10)", &ctx(), &outputs()), json!(5.0));
    assert_eq!(evaluate("clamp(-5, 0, 10)", &ctx(), &outputs()), json!(0.0));
    assert_eq!(
        evaluate("clamp(15, 0, 10)", &ctx(), &outputs()),
        json!(10.0)
    );
}

// --- root variable shortcuts in expressions ---

#[test]
fn eval_config_shortcut() {
    assert_eq!(evaluate("config.limit", &ctx(), &outputs()), json!(100));
}

#[test]
fn eval_data_shortcut() {
    assert_eq!(
        evaluate("data.user.name", &ctx(), &outputs()),
        json!("Alice")
    );
}

#[test]
fn eval_runtime_shortcut() {
    let ctx = ExecutionContext {
        data: json!({}),
        config: json!({}),
        runtime: orch8_types::context::RuntimeContext {
            attempt: 3,
            ..Default::default()
        },
        ..Default::default()
    };
    assert_eq!(evaluate("runtime.attempt", &ctx, &json!({})), json!(3));
}

#[test]
fn eval_runtime_fast_path_matches_scalar_fields() {
    // The typed fast-path must agree with the serialize-then-navigate
    // fallback for every scalar field, including the present/absent
    // instance_id case.
    let ctx = ExecutionContext {
        runtime: orch8_types::context::RuntimeContext {
            attempt: 5,
            total_steps_executed: 42,
            dry_run: true,
            instance_id: Some("inst-1".into()),
            ..Default::default()
        },
        ..Default::default()
    };
    let out = json!({});
    assert_eq!(evaluate("runtime.attempt", &ctx, &out), json!(5));
    assert_eq!(
        evaluate("runtime.total_steps_executed", &ctx, &out),
        json!(42)
    );
    assert_eq!(evaluate("runtime.dry_run", &ctx, &out), json!(true));
    assert_eq!(
        evaluate("runtime.dry_run_auto_approve", &ctx, &out),
        json!(false)
    );
    assert_eq!(evaluate("runtime.instance_id", &ctx, &out), json!("inst-1"));

    // Absent instance_id → Null (matches navigate_json's not-found).
    let ctx_none = ExecutionContext::default();
    assert_eq!(
        evaluate("runtime.instance_id", &ctx_none, &out),
        serde_json::Value::Null
    );
    // A field not in the fast-path list still resolves via the fallback.
    assert_eq!(
        evaluate("runtime.started_at", &ctx_none, &out),
        serde_json::Value::Null
    );
}

// -----------------------------------------------------------------------
// Warning-capture test infrastructure
// -----------------------------------------------------------------------

use super::test_warning_capture::CapturedWarning;

fn capture_warnings<F: FnOnce()>(f: F) -> Vec<CapturedWarning> {
    test_warning_capture::capture(f)
        .into_iter()
        .filter(|w| w.message.contains("expression arithmetic"))
        .collect()
}

fn eval_expr(expr: &str, c: &ExecutionContext, o: &serde_json::Value) -> serde_json::Value {
    evaluate(expr, c, o)
}

// -----------------------------------------------------------------------
// Null / non-numeric operands → null return value
// -----------------------------------------------------------------------

#[test]
fn add_null_left_returns_null() {
    let c = ctx();
    let o = json!({"s": {"val": null, "num": 5}});
    assert_eq!(eval_expr("steps.s.val + steps.s.num", &c, &o), json!(null));
}

#[test]
fn add_null_right_returns_null() {
    let c = ctx();
    let o = json!({"s": {"num": 5, "val": null}});
    assert_eq!(eval_expr("steps.s.num + steps.s.val", &c, &o), json!(null));
}

#[test]
fn add_both_null_returns_null() {
    let c = ctx();
    let o = json!({"s": {"a": null, "b": null}});
    assert_eq!(eval_expr("steps.s.a + steps.s.b", &c, &o), json!(null));
}

#[test]
fn sub_null_operand_returns_null() {
    let c = ctx();
    let o = json!({"s": {"a": null, "b": 10}});
    assert_eq!(eval_expr("steps.s.a - steps.s.b", &c, &o), json!(null));
}

#[test]
fn sub_object_operand_returns_null() {
    let c = ctx();
    let o = json!({"s": {"obj": {"price": 0.5}, "b": 10}});
    assert_eq!(eval_expr("steps.s.obj - steps.s.b", &c, &o), json!(null));
}

#[test]
fn mul_null_operand_returns_null() {
    let c = ctx();
    let o = json!({"s": {"a": null, "b": 100}});
    assert_eq!(eval_expr("steps.s.a * steps.s.b", &c, &o), json!(null));
}

#[test]
fn mul_array_operand_returns_null() {
    let c = ctx();
    let o = json!({"s": {"arr": [1,2,3], "b": 2}});
    assert_eq!(eval_expr("steps.s.arr * steps.s.b", &c, &o), json!(null));
}

#[test]
fn div_null_operand_returns_null() {
    let c = ctx();
    let o = json!({"s": {"a": 10, "b": null}});
    assert_eq!(eval_expr("steps.s.a / steps.s.b", &c, &o), json!(null));
}

#[test]
fn div_by_zero_returns_null() {
    let c = ctx();
    let o = json!({"s": {"a": 10, "b": 0}});
    assert_eq!(eval_expr("steps.s.a / steps.s.b", &c, &o), json!(null));
}

#[test]
fn div_both_null_returns_null() {
    let c = ctx();
    let o = json!({"s": {"a": null, "b": null}});
    assert_eq!(eval_expr("steps.s.a / steps.s.b", &c, &o), json!(null));
}

#[test]
fn negate_null_returns_null() {
    let c = ctx();
    let o = json!({"s": {"val": null}});
    assert_eq!(eval_expr("-steps.s.val", &c, &o), json!(null));
}

#[test]
fn negate_object_returns_null() {
    let c = ctx();
    let o = json!({"s": {"obj": {"x": 1}}});
    assert_eq!(eval_expr("-steps.s.obj", &c, &o), json!(null));
}

#[test]
fn negate_array_returns_null() {
    let c = ctx();
    let o = json!({"s": {"arr": [1, 2]}});
    assert_eq!(eval_expr("-steps.s.arr", &c, &o), json!(null));
}

#[test]
fn negate_non_numeric_string_returns_null() {
    let c = ctx();
    let o = json!({"s": {"val": "hello"}});
    assert_eq!(eval_expr("-steps.s.val", &c, &o), json!(null));
}

#[test]
fn add_non_numeric_string_returns_null() {
    let c = ctx();
    let o = json!({"s": {"a": "hello", "b": 5}});
    assert_eq!(eval_expr("steps.s.a + steps.s.b", &c, &o), json!(null));
}

#[test]
fn sub_non_numeric_string_returns_null() {
    let c = ctx();
    let o = json!({"s": {"a": 10, "b": "world"}});
    assert_eq!(eval_expr("steps.s.a - steps.s.b", &c, &o), json!(null));
}

#[test]
fn mul_non_numeric_string_returns_null() {
    let c = ctx();
    let o = json!({"s": {"a": "abc", "b": "def"}});
    assert_eq!(eval_expr("steps.s.a * steps.s.b", &c, &o), json!(null));
}

#[test]
fn div_non_numeric_string_returns_null() {
    let c = ctx();
    let o = json!({"s": {"a": "xyz", "b": 2}});
    assert_eq!(eval_expr("steps.s.a / steps.s.b", &c, &o), json!(null));
}

// --- missing paths resolve to null in arithmetic ---

#[test]
fn add_missing_path_returns_null() {
    let c = ctx();
    let o = json!({"s": {"a": 5}});
    assert_eq!(
        eval_expr("steps.s.a + steps.s.missing", &c, &o),
        json!(null)
    );
}

#[test]
fn sub_missing_path_returns_null() {
    let c = ctx();
    let o = json!({"s": {"a": 5}});
    assert_eq!(
        eval_expr("steps.s.a - steps.s.missing", &c, &o),
        json!(null)
    );
}

// --- valid arithmetic still works ---

#[test]
fn add_two_numbers() {
    let c = ctx();
    let o = json!({"s": {"a": 3, "b": 7}});
    assert_eq!(eval_expr("steps.s.a + steps.s.b", &c, &o), json!(10.0));
}

#[test]
fn sub_two_numbers() {
    let c = ctx();
    let o = json!({"s": {"a": 10, "b": 3}});
    assert_eq!(eval_expr("steps.s.a - steps.s.b", &c, &o), json!(7.0));
}

#[test]
fn mul_two_numbers() {
    let c = ctx();
    let o = json!({"s": {"a": 4, "b": 5}});
    assert_eq!(eval_expr("steps.s.a * steps.s.b", &c, &o), json!(20.0));
}

#[test]
fn div_two_numbers() {
    let c = ctx();
    let o = json!({"s": {"a": 20, "b": 4}});
    assert_eq!(eval_expr("steps.s.a / steps.s.b", &c, &o), json!(5.0));
}

#[test]
fn negate_number_works() {
    let c = ctx();
    let o = json!({"s": {"val": 42}});
    assert_eq!(eval_expr("-steps.s.val", &c, &o), json!(-42.0));
}

#[test]
fn add_string_coercion_numbers() {
    let c = ctx();
    let o = json!({"s": {"a": "3.5", "b": 2}});
    assert_eq!(eval_expr("steps.s.a + steps.s.b", &c, &o), json!(5.5));
}

#[test]
fn sub_string_coercion_numbers() {
    let c = ctx();
    let o = json!({"s": {"a": "10", "b": "3"}});
    assert_eq!(eval_expr("steps.s.a - steps.s.b", &c, &o), json!(7.0));
}

#[test]
fn negate_numeric_string_works() {
    let c = ctx();
    let o = json!({"s": {"val": "7.5"}});
    assert_eq!(eval_expr("-steps.s.val", &c, &o), json!(-7.5));
}

#[test]
fn bool_true_coerces_to_one_in_arithmetic() {
    let c = ctx();
    let o = json!({"s": {"a": true, "b": 5}});
    assert_eq!(eval_expr("steps.s.a + steps.s.b", &c, &o), json!(6.0));
}

#[test]
fn bool_false_coerces_to_zero_in_arithmetic() {
    let c = ctx();
    let o = json!({"s": {"a": false, "b": 10}});
    assert_eq!(eval_expr("steps.s.a + steps.s.b", &c, &o), json!(10.0));
}

// --- complex expressions ---

#[test]
fn complex_expression_with_null_intermediate() {
    let c = ctx();
    let o = json!({"s": {"a": null, "b": 10}});
    assert_eq!(
        eval_expr("(steps.s.a - steps.s.b) * 100", &c, &o),
        json!(null)
    );
}

#[test]
fn complex_expression_with_valid_numbers() {
    let c = ctx();
    let o = json!({"s": {"est": 0.65, "price": 0.5}});
    let result = eval_expr("(steps.s.est - steps.s.price) * 100", &c, &o);
    let val = result.as_f64().unwrap();
    assert!((val - 15.0).abs() < 0.001);
}

// -----------------------------------------------------------------------
// Warning emission: verify message AND structured fields
// -----------------------------------------------------------------------

#[test]
fn warn_on_null_addition_with_fields() {
    let c = ctx();
    let o = json!({"s": {"a": null, "b": 5}});
    let warnings = capture_warnings(|| {
        eval_expr("steps.s.a + steps.s.b", &c, &o);
    });
    assert_eq!(
        warnings.len(),
        1,
        "expected exactly 1 warning, got: {warnings:?}"
    );
    let w = &warnings[0];
    assert!(w.message.contains("non-numeric operand in addition"));
    assert_eq!(w.fields.get("left").map(String::as_str), Some("null"));
    assert_eq!(w.fields.get("right").map(String::as_str), Some("5"));
}

#[test]
fn warn_on_null_subtraction_with_fields() {
    let c = ctx();
    let o = json!({"s": {"a": null, "b": 10}});
    let warnings = capture_warnings(|| {
        let result = eval_expr("steps.s.a - steps.s.b", &c, &o);
        assert_eq!(result, json!(null));
    });
    assert_eq!(warnings.len(), 1);
    let w = &warnings[0];
    assert!(w.message.contains("non-numeric operand in subtraction"));
    assert_eq!(w.fields.get("left").map(String::as_str), Some("null"));
    assert_eq!(w.fields.get("right").map(String::as_str), Some("10"));
}

#[test]
fn warn_on_null_multiplication_with_fields() {
    let c = ctx();
    let o = json!({"s": {"a": null, "b": 5}});
    let warnings = capture_warnings(|| {
        eval_expr("steps.s.a * steps.s.b", &c, &o);
    });
    assert_eq!(warnings.len(), 1);
    assert!(
        warnings[0]
            .message
            .contains("non-numeric operand in multiplication")
    );
    assert_eq!(
        warnings[0].fields.get("left").map(String::as_str),
        Some("null")
    );
}

#[test]
fn warn_on_division_by_zero_with_fields() {
    let c = ctx();
    let o = json!({"s": {"a": 10, "b": 0}});
    let warnings = capture_warnings(|| {
        let result = eval_expr("steps.s.a / steps.s.b", &c, &o);
        assert_eq!(result, json!(null));
    });
    assert_eq!(warnings.len(), 1);
    assert!(warnings[0].message.contains("division by zero"));
    assert_eq!(
        warnings[0].fields.get("left").map(String::as_str),
        Some("10")
    );
    assert_eq!(
        warnings[0].fields.get("right").map(String::as_str),
        Some("0")
    );
}

#[test]
fn warn_on_null_division_with_fields() {
    let c = ctx();
    let o = json!({"s": {"a": 10, "b": null}});
    let warnings = capture_warnings(|| {
        eval_expr("steps.s.a / steps.s.b", &c, &o);
    });
    assert_eq!(warnings.len(), 1);
    assert!(
        warnings[0]
            .message
            .contains("non-numeric operand in division")
    );
    assert_eq!(
        warnings[0].fields.get("right").map(String::as_str),
        Some("null")
    );
}

#[test]
fn warn_on_object_subtraction_includes_serialized_object() {
    let c = ctx();
    let o = json!({"s": {"obj": {"price": 0.5}, "b": 10}});
    let warnings = capture_warnings(|| {
        eval_expr("steps.s.obj - steps.s.b", &c, &o);
    });
    assert_eq!(warnings.len(), 1);
    assert!(
        warnings[0]
            .message
            .contains("non-numeric operand in subtraction")
    );
    let left = warnings[0].fields.get("left").unwrap();
    assert!(
        left.contains("price"),
        "left field should contain the object, got: {left}"
    );
}

#[test]
fn warn_on_array_multiplication_includes_serialized_array() {
    let c = ctx();
    let o = json!({"s": {"arr": [1,2,3], "b": 2}});
    let warnings = capture_warnings(|| {
        eval_expr("steps.s.arr * steps.s.b", &c, &o);
    });
    assert_eq!(warnings.len(), 1);
    assert!(
        warnings[0]
            .message
            .contains("non-numeric operand in multiplication")
    );
    let left = warnings[0].fields.get("left").unwrap();
    assert!(
        left.contains('['),
        "left field should contain the array, got: {left}"
    );
}

#[test]
fn warn_on_negation_of_null_with_field() {
    let c = ctx();
    let o = json!({"s": {"val": null}});
    let warnings = capture_warnings(|| {
        eval_expr("-steps.s.val", &c, &o);
    });
    assert_eq!(warnings.len(), 1);
    assert!(
        warnings[0]
            .message
            .contains("non-numeric operand in negation")
    );
    assert_eq!(
        warnings[0].fields.get("value").map(String::as_str),
        Some("null")
    );
}

#[test]
fn warn_on_negation_of_object_with_field() {
    let c = ctx();
    let o = json!({"s": {"obj": {"x": 1}}});
    let warnings = capture_warnings(|| {
        eval_expr("-steps.s.obj", &c, &o);
    });
    assert_eq!(warnings.len(), 1);
    assert!(
        warnings[0]
            .message
            .contains("non-numeric operand in negation")
    );
    let val = warnings[0].fields.get("value").unwrap();
    assert!(
        val.contains('x'),
        "value field should contain the object, got: {val}"
    );
}

#[test]
fn warn_on_non_numeric_string_addition() {
    let c = ctx();
    let o = json!({"s": {"a": "hello", "b": 5}});
    let warnings = capture_warnings(|| {
        eval_expr("steps.s.a + steps.s.b", &c, &o);
    });
    assert_eq!(warnings.len(), 1);
    assert!(
        warnings[0]
            .message
            .contains("non-numeric operand in addition")
    );
    assert!(warnings[0].fields.get("left").unwrap().contains("hello"));
}

// --- no false positives ---

#[test]
fn no_warn_on_valid_arithmetic() {
    let c = ctx();
    let o = json!({"s": {"a": 10, "b": 3}});
    let warnings = capture_warnings(|| {
        let result = eval_expr("steps.s.a - steps.s.b", &c, &o);
        assert_eq!(result, json!(7.0));
    });
    assert!(
        warnings.is_empty(),
        "no warnings expected for valid arithmetic, got: {warnings:?}"
    );
}

#[test]
fn no_warn_on_string_coercion_arithmetic() {
    let c = ctx();
    let o = json!({"s": {"a": "3.5", "b": 2}});
    let warnings = capture_warnings(|| {
        eval_expr("steps.s.a + steps.s.b", &c, &o);
    });
    assert!(
        warnings.is_empty(),
        "numeric string coercion should not warn, got: {warnings:?}"
    );
}

#[test]
fn no_warn_on_bool_arithmetic() {
    let c = ctx();
    let o = json!({"s": {"a": true, "b": 5}});
    let warnings = capture_warnings(|| {
        eval_expr("steps.s.a + steps.s.b", &c, &o);
    });
    assert!(
        warnings.is_empty(),
        "bool coercion should not warn, got: {warnings:?}"
    );
}

#[test]
fn no_warn_on_negation_of_number() {
    let c = ctx();
    let o = json!({"s": {"val": 42}});
    let warnings = capture_warnings(|| {
        eval_expr("-steps.s.val", &c, &o);
    });
    assert!(
        warnings.is_empty(),
        "negation of number should not warn, got: {warnings:?}"
    );
}

// --- cascade: chained null produces exactly the expected number of warnings ---

#[test]
fn cascade_null_sub_then_mul_produces_two_warnings() {
    let c = ctx();
    let o = json!({"s": {"a": null, "b": 10}});
    let warnings = capture_warnings(|| {
        let result = eval_expr("(steps.s.a - steps.s.b) * 100", &c, &o);
        assert_eq!(result, json!(null));
    });
    assert_eq!(
        warnings.len(),
        2,
        "expected 2 warnings (sub then mul), got {}: {warnings:?}",
        warnings.len()
    );
    assert!(warnings[0].message.contains("subtraction"));
    assert!(warnings[1].message.contains("multiplication"));
}

#[test]
fn cascade_null_add_then_div_produces_two_warnings() {
    let c = ctx();
    let o = json!({"s": {"a": null, "b": 5}});
    let warnings = capture_warnings(|| {
        let result = eval_expr("(steps.s.a + steps.s.b) / 10", &c, &o);
        assert_eq!(result, json!(null));
    });
    assert_eq!(warnings.len(), 2);
    assert!(warnings[0].message.contains("addition"));
    assert!(warnings[1].message.contains("division"));
}

#[test]
fn triple_cascade_null_across_three_ops() {
    let c = ctx();
    let o = json!({"s": {"a": null, "b": 10}});
    let warnings = capture_warnings(|| {
        let result = eval_expr("(steps.s.a - steps.s.b) * 100 + 1", &c, &o);
        assert_eq!(result, json!(null));
    });
    assert_eq!(
        warnings.len(),
        3,
        "expected 3 warnings (sub, mul, add), got {}: {warnings:?}",
        warnings.len()
    );
}
