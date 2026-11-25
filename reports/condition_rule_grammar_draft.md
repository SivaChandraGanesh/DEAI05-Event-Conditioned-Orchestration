# DEAI-05: Condition Rule-Grammar Specification & Parser Foundation

**Project:** Event-Conditioned Data Pipeline Trigger and Dependency Orchestration Framework Using Python, Apache Kafka and Apache Airflow  
**Status:** Parser, Kleene Three-Valued Evaluator & Config Integration Implemented (`src/engine/grammar/`); Generalized Runtime Dispatch Pending  
**Target Milestone:** Semester VII (O1/O2 Foundation) & Capstone Extension  
**Author:** DEAI-05 Project Team  
**Date:** November 2026  

---

## 1. Purpose and Scope

### 1.1 Limitation of Current Prototype
The current DEAI-05 prototype enforces dependency evaluation via `PipelineConfig.trigger_condition == "ALL"`. Under this policy, every dataset registered in `PipelineConfig.required_datasets` must reach `STATUS_READY` (typically with matching dataset versions) before the downstream pipeline run is triggered.

While `ALL` is mathematically sound and sufficient for standard multi-source ETL joins (such as banking end-of-day reconciliation across transactions, accounts, and market feeds), it cannot express real-world data engineering dependency patterns:
1. **Optional Enrichment Streams:** Auxiliary datasets (e.g., promotional codes, metadata tags, exchange-rate overrides) that should enrich data if present within a SLA window but must not block downstream batch processing if delayed.
2. **Quorum / Fan-in Triggers:** Pipelines that ingest partition-level or regional event feeds (e.g., 3 out of 5 regional payment gateways) and should execute when a minimum quorum is satisfied.
3. **Alternative Ingestion Paths (Branching):** Pipelines that can be triggered either by a real-time CDC micro-batch stream *or* by a bulk daily flat-file dump (`stream_a OR batch_b`).
4. **Complex Nested Logic:** Multi-tier dependency expressions combining strict joins and alternatives, such as `(A AND B) OR (C AND D)`.
5. **Negative Invalidation Gates:** Inhibitor conditions that prevent execution if a data-quality failure or blacklist update event was observed.

### 1.2 Scope Boundary & Current Implementation Status
This specification documents the formal syntax, evaluation semantics, truth tables, validation rules, and integration roadmap for an extensible condition grammar.

> [!IMPORTANT]
> **Implementation Boundary:**
> - **Implemented:** Tokenizer (`lexer.py`), immutable AST (`ast.py`), recursive-descent parser and static dataset validator (`parser.py`), `ERR_GRAM_001`–`ERR_GRAM_010` (`errors.py`), strong Kleene three-valued evaluator (`evaluator.py`, including `evaluate_rule`, `evaluate_config_rule`, and factual diagnostics), backward-compatible `PipelineConfig.condition_rule` / `config_loader.py` validation, AND `Orchestrator` / `evaluate_condition()` execution of the `ALL`-equivalent runtime subset (`ALL(...)`, single-dataset `d`, and non-duplicate `AND` conjunctions matching `required_datasets`). See [o1_engineering_contract.md](o1_engineering_contract.md).
> - **Pending (Not Implemented):** Generalized runtime dispatch in `Orchestrator.process()` for `ANY`, `AT_LEAST`, `OR`, and `NOT` expressions, plus generalized witness/epoch trigger-key semantics. Unsupported runtime constructs remain rejected prior to storage mutation or dispatch while continuing to work in standalone `evaluate_config_rule()`.

---

## 2. Proposed Rule Syntax

The proposed condition language is a declarative domain-specific language (DSL) supporting boolean combinators, dataset references, quorum thresholds, and nested grouping.

### 2.1 Language Constructs
- **Dataset Reference:** A case-sensitive identifier representing an ingested dataset (e.g., `ratings`, `users`, `watch_history`).
- **Boolean Operators:**
  - `AND`: Logical conjunction. Both sub-expressions must be satisfied.
  - `OR`: Logical disjunction. At least one sub-expression must be satisfied.
  - `NOT`: Logical inversion. Inverts the boolean truth value of the sub-expression.
- **Grouping:** Parentheses `( ... )` to override default operator precedence.
- **Built-in Combinators:**
  - `ALL(d1, d2, ..., dn)`: Equivalent to `d1 AND d2 AND ... AND dn`.
  - `ANY(d1, d2, ..., dn)`: Equivalent to `d1 OR d2 OR ... OR dn`.
  - `AT_LEAST(k, d1, d2, ..., dn)`: Quorum threshold; evaluates to satisfied if at least `k` distinct datasets out of the argument list are in `STATUS_READY`.

### 2.2 Operator Precedence and Associativity
From highest to lowest precedence:
1. Parentheses `( ... )` and Combinator function calls (`ALL`, `ANY`, `AT_LEAST`)
2. Unary prefix `NOT`
3. Binary `AND` (left-associative)
4. Binary `OR` (left-associative)

---

## 3. Formal EBNF Grammar

The grammar is specified in Extended Backus-Naur Form (ISO/IEC 14977 compatible):

```ebnf
(* ========================================================================== *)
(* DEAI-05 Condition Rule Grammar (EBNF)                                      *)
(* ========================================================================== *)

condition_expression
    = or_expression ;

or_expression
    = and_expression , { "OR" , and_expression } ;

and_expression
    = unary_expression , { "AND" , unary_expression } ;

unary_expression
    = [ "NOT" ] , primary_expression ;

primary_expression
    = combinator_expression
    | dataset_reference
    | "(" , condition_expression , ")" ;

combinator_expression
    = all_combinator
    | any_combinator
    | at_least_combinator ;

all_combinator
    = "ALL" , "(" , dataset_list , ")" ;

any_combinator
    = "ANY" , "(" , dataset_list , ")" ;

at_least_combinator
    = "AT_LEAST" , "(" , integer_literal , "," , dataset_list , ")" ;

dataset_list
    = dataset_reference , { "," , dataset_reference } ;

dataset_reference
    = identifier ;

identifier
    = letter_or_underscore , { letter_digit_or_underscore } ;

integer_literal
    = non_zero_digit , { digit } ;

letter_or_underscore
    = "A" | "B" | "C" | "D" | "E" | "F" | "G" | "H" | "I" | "J" | "K" | "L" | "M"
    | "N" | "O" | "P" | "Q" | "R" | "S" | "T" | "U" | "V" | "W" | "X" | "Y" | "Z"
    | "a" | "b" | "c" | "d" | "e" | "f" | "g" | "h" | "i" | "j" | "k" | "l" | "m"
    | "n" | "o" | "p" | "q" | "r" | "s" | "t" | "u" | "v" | "w" | "x" | "y" | "z"
    | "_" ;

letter_digit_or_underscore
    = letter_or_underscore | digit ;

digit
    = "0" | non_zero_digit ;

non_zero_digit
    = "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" ;
```

---

## 4. Three-Valued Evaluation Semantics

In an asynchronous event-driven pipeline orchestrator, dependency evaluation cannot use simple two-valued (Boolean) logic:
- If a dataset has not arrived, it is currently missing (`STATUS_MISSING`), but it **may arrive in the future**.
- Treating a missing dataset simply as `FALSE` would cause an expression like `NOT dataset_a` to immediately evaluate to `TRUE` on startup before any events arrive, spuriously triggering the pipeline!

To avoid premature triggers and soundly handle pending asynchronous events, DEAI-05 adopts **Kleene Strong Three-Valued Logic ($K_3$)**:

### 4.1 Truth Values
1. **`TRUE` ($\mathbf{T}$):** The dependency condition is definitively **satisfied**. The orchestrator issues `VERDICT_TRIGGERED`, transitions run state to `PENDING`, and triggers the downstream pipeline.
2. **`FALSE` ($\mathbf{F}$):** The dependency condition is definitively **contradicted / unsatisfiable** under current state rules (e.g. an explicit negative guard is active). The orchestrator issues `VERDICT_BLOCKED`.
3. **`UNKNOWN` ($\mathbf{U}$):** The state has **incomplete information**. One or more prerequisite datasets have not yet arrived. The orchestrator issues `VERDICT_BLOCKED` and continues waiting for subsequent incoming events.

### 4.2 Dataset State to Truth Value Mapping
For an individual dataset reference $d$:
- If $d \in \text{StateStore}$ and $\text{status}(d) == \text{STATUS\_READY}$ (and matches version/freshness criteria): $\text{Eval}(d) = \mathbf{T}$.
- If $d \notin \text{StateStore}$ or $\text{status}(d) == \text{STATUS\_MISSING}$: $\text{Eval}(d) = \mathbf{U}$ (it has not arrived yet).
- If $\text{status}(d) == \text{STATUS\_CORRUPTED}$ or permanently failed: $\text{Eval}(d) = \mathbf{F}$.

---

## 5. Truth Tables (Kleene $K_3$ Logic)

### 5.1 Conjunction (`AND`)
$A \land B$ is `TRUE` only if both are `TRUE`. If either operand is `FALSE`, the entire conjunction is permanently `FALSE` regardless of pending inputs. If one is `TRUE` and one is `UNKNOWN`, the result is `UNKNOWN` (waiting).

| Operand $A$ | Operand $B$ | $A \text{ AND } B$ | Operational Meaning |
| :--- | :--- | :--- | :--- |
| **`TRUE`** | **`TRUE`** | **`TRUE`** | Both datasets ready $\rightarrow$ Trigger pipeline |
| **`TRUE`** | **`FALSE`** | **`FALSE`** | One ready, one failed/invalid $\rightarrow$ Blocked |
| **`TRUE`** | **`UNKNOWN`** | **`UNKNOWN`** | One ready, waiting for second $\rightarrow$ Wait |
| **`FALSE`** | **`TRUE`** | **`FALSE`** | One failed $\rightarrow$ Blocked |
| **`FALSE`** | **`FALSE`** | **`FALSE`** | Both failed $\rightarrow$ Blocked |
| **`FALSE`** | **`UNKNOWN`** | **`FALSE`** | One failed $\rightarrow$ Short-circuit blocked |
| **`UNKNOWN`** | **`TRUE`** | **`UNKNOWN`** | Waiting for first $\rightarrow$ Wait |
| **`UNKNOWN`** | **`FALSE`** | **`FALSE`** | One failed $\rightarrow$ Short-circuit blocked |
| **`UNKNOWN`** | **`UNKNOWN`** | **`UNKNOWN`** | Neither arrived $\rightarrow$ Wait |

### 5.2 Disjunction (`OR`)
$A \lor B$ is `TRUE` if *at least one* operand is `TRUE` (short-circuit satisfaction). It is `FALSE` only if both are `FALSE`. If neither is `TRUE` but at least one is `UNKNOWN`, the result is `UNKNOWN`.

| Operand $A$ | Operand $B$ | $A \text{ OR } B$ | Operational Meaning |
| :--- | :--- | :--- | :--- |
| **`TRUE`** | **`TRUE`** | **`TRUE`** | Both ready $\rightarrow$ Trigger pipeline |
| **`TRUE`** | **`FALSE`** | **`TRUE`** | First ready (alternative satisfied) $\rightarrow$ Trigger |
| **`TRUE`** | **`UNKNOWN`** | **`TRUE`** | First ready (short-circuit wait) $\rightarrow$ Trigger |
| **`FALSE`** | **`TRUE`** | **`TRUE`** | Second ready $\rightarrow$ Trigger |
| **`FALSE`** | **`FALSE`** | **`FALSE`** | Both failed $\rightarrow$ Blocked |
| **`FALSE`** | **`UNKNOWN`** | **`UNKNOWN`** | One failed, waiting for alternative $\rightarrow$ Wait |
| **`UNKNOWN`** | **`TRUE`** | **`TRUE`** | Second ready (short-circuit wait) $\rightarrow$ Trigger |
| **`UNKNOWN`** | **`FALSE`** | **`UNKNOWN`** | Waiting for first alternative $\rightarrow$ Wait |
| **`UNKNOWN`** | **`UNKNOWN`** | **`UNKNOWN`** | Neither arrived $\rightarrow$ Wait |

### 5.3 Negation (`NOT`)
$\neg A$ inverts `TRUE` and `FALSE`, but leaves `UNKNOWN` as `UNKNOWN`. Crucially, an absent dataset ($\mathbf{U}$) does **not** evaluate to `TRUE` under `NOT`!

| Operand $A$ | $\text{NOT } A$ | Operational Meaning |
| :--- | :--- | :--- |
| **`TRUE`** | **`FALSE`** | Dataset is present $\rightarrow$ Inverted to FALSE |
| **`FALSE`** | **`TRUE`** | Condition definitively negated $\rightarrow$ TRUE |
| **`UNKNOWN`** | **`UNKNOWN`** | Dataset has not arrived yet $\rightarrow$ Stays UNKNOWN (prevents premature trigger) |

### 5.4 Threshold Combinator (`AT_LEAST(k, d1, ..., dn)`)
Let $T$ be count of operands evaluating to `TRUE`, and $U$ be count of operands evaluating to `UNKNOWN`:
- If $T \ge k$: Result is **`TRUE`** (quorum reached, trigger pipeline).
- If $T + U < k$: Result is **`FALSE`** (mathematically impossible to reach quorum even if all pending datasets arrive).
- Otherwise: Result is **`UNKNOWN`** (quorum not yet reached, but enough pending datasets remain to potentially satisfy threshold).

---

## 6. Concrete Pipeline Examples (Movie Analytics Workload)

Using the capstone's standard reference domain (`movie_analytics`) with datasets `ratings`, `users`, and `watch_history`:

### Example 1: Strict Conjunction (Join)
- **Expression:** `ratings AND users` (or `ALL(ratings, users)`)
- **Use Case:** Daily user-rating aggregation pipeline requiring both the master user profile table and the day's rating logs.
- **Trace:**
  1. Startup state: `ratings`=UNKNOWN, `users`=UNKNOWN $\rightarrow$ UNKNOWN AND UNKNOWN = **UNKNOWN** (Blocked).
  2. Event `(dataset='ratings', version='v1')` arrives: `ratings`=TRUE, `users`=UNKNOWN $\rightarrow$ TRUE AND UNKNOWN = **UNKNOWN** (Blocked).
  3. Event `(dataset='users', version='v1')` arrives: `ratings`=TRUE, `users`=TRUE $\rightarrow$ TRUE AND TRUE = **TRUE** ($\rightarrow$ **Trigger Pipeline**).

### Example 2: Dual-Path Ingestion (Alternative Feeds)
- **Expression:** `(ratings AND users) OR watch_history`
- **Use Case:** Personalized movie recommendation pipeline. It can run either if the full demographic batch (`ratings` AND `users`) is ready, OR if the real-time session feed (`watch_history`) publishes its daily roll-up.
- **Trace:**
  1. Event `(dataset='watch_history', version='v1')` arrives before batch tables:
     - `ratings`=UNKNOWN, `users`=UNKNOWN $\rightarrow$ `(UNKNOWN AND UNKNOWN) OR TRUE` = `UNKNOWN OR TRUE` = **TRUE**.
  2. **Result:** Pipeline triggers immediately on `watch_history` without waiting for `ratings` or `users`.

### Example 3: Quorum Fan-In
- **Expression:** `AT_LEAST(2, ratings, users, watch_history)`
- **Use Case:** Feature store preprocessing job that can produce preliminary embeddings as soon as any 2 of the 3 primary analytical feeds are updated.
- **Trace:**
  1. Event `ratings` arrives: $T=1, U=2, k=2$. $T < 2$ and $T+U = 3 \ge 2 \rightarrow$ **UNKNOWN** (Blocked).
  2. Event `watch_history` arrives: $T=2, U=1, k=2$. $T \ge 2 \rightarrow$ **TRUE** ($\rightarrow$ **Trigger Pipeline**).
  3. Event `users` arrives later: Evaluated against run registry. Since logical run for version `v1` already exists and triggered, handled idempotently without re-triggering.

---

## 7. Validation and Error Cases

The grammar parser and compiler must perform static semantic validation before pipeline deployment:

| Code | Validation Check | Example Malformed Input | Error Handling Policy |
| :--- | :--- | :--- | :--- |
| `ERR_GRAM_001` | **Unknown Dataset Reference** | `ratings AND non_existent_table` | Reject configuration at startup with schema validation error. |
| `ERR_GRAM_002` | **Empty Dataset List** | `ALL()` or `ANY()` or `AT_LEAST(2)` | Syntax error: combinators require at least one dataset parameter. |
| `ERR_GRAM_003` | **Invalid Quorum Threshold ($k \le 0$)** | `AT_LEAST(0, ratings, users)` | Static error: threshold $k$ must be a positive integer $\ge 1$. |
| `ERR_GRAM_004` | **Quorum Threshold Exceeds Size ($k > N$)** | `AT_LEAST(4, ratings, users, watch_history)` | Static error: threshold $k=4$ exceeds parameter count $N=3$. |
| `ERR_GRAM_005` | **Mismatched Parentheses** | `(ratings AND users` or `ratings AND users)` | Parse error during tokenization/parsing with character offset. |
| `ERR_GRAM_006` | **Duplicate Dataset References** | `ALL(ratings, users, ratings)` | Static semantic warning or rejection to prevent double-counting. |
| `ERR_GRAM_007` | **Consecutive Binary Operators** | `ratings AND AND users` | Parse error: unexpected binary operator token. |
| `ERR_GRAM_008` | **Dangling Operator** | `ratings AND` | Parse error: premature end of input expecting primary expression. |

---

## 8. Freshness and Versioning Considerations

See [reports/event_time_freshness_contract.md](event_time_freshness_contract.md) and [reports/partition_state_contract.md](partition_state_contract.md) for the implemented per-dataset freshness-window specification (`freshness_windows_seconds`, strict timezone-aware UTC normalization, pre-mutation future-timestamp rejection, inclusive `0 <= age_seconds <= window_seconds` boundary, `MISSING` vs. `EXPIRED` vs. `FUTURE` diagnostics, and mapping expired/future data to `TruthValue.UNKNOWN` under $K_3$) and same-partition evaluation/scoping rules (`partition_mode="SAME_PARTITION"`, `(dataset_name, partition_key)` state keys).

The condition grammar must integrate cleanly with DEAI-05's version ordering and replay protection invariants:

1. **Version Alignment Policy:**
   - Multi-dataset expressions (e.g. `ratings AND users`) require version alignment. The default rule requires all operands satisfying the expression to share the same target version string (e.g. `v1`).
   - If `ratings(v2)` arrives while `users` is only at `v1`, the orchestrator evaluates `v1` and `v2` as distinct logical run scopes.
2. **Replay and Stale Event Rejection:**
   - As established in Semester VII Task 2, events with `sequence_number <= current_sequence` or older versions are rejected *prior* to condition evaluation (`OUTCOME_DUPLICATE_EVENT` or `OUTCOME_STALE_EVENT`).
   - A rejected event never updates state and therefore never triggers rule re-evaluation.
3. **Run Idempotency Key:**
   - Logical run keys in the `RunRegistry` will incorporate the evaluated sub-graph or version tuple:  
     $$\text{run\_id} = \text{hash}(\text{pipeline\_name}, \text{rule\_id}, \text{dataset\_version\_tuple})$$
   - Once a run is created in `STATUS_PENDING` or `STATUS_TRIGGERED`, subsequent events satisfying an already-triggered condition evaluate to `VERDICT_BLOCKED` (already executed).

---

## 9. Implementation Architecture & Roadmap

### 9.1 Implemented & Planned Modules under `src/engine/grammar/`
The rule language module under `src/engine/grammar/` is structured cleanly into modular components:
1. `errors.py` (**Implemented**): Structured exception hierarchy (`RuleGrammarError`, `RuleLexError`, `RuleSyntaxError`, `RuleValidationError`) and error codes `ERR_GRAM_001`–`ERR_GRAM_010` (extending the draft `001`–`008` table with `ERR_GRAM_009` for lexical/empty-rule errors and `ERR_GRAM_010` for max nesting-depth limits).
2. `lexer.py` (**Implemented**): Deterministic standard-library tokenizer emitting `Token(type, value, line, column, position)` with case-sensitive uppercase keywords (`ALL`, `ANY`, `AT_LEAST`, `AND`, `OR`, `NOT`).
3. `ast.py` (**Implemented**): Immutable AST dataclasses (`DatasetNode`, `AllNode`, `AnyNode`, `AtLeastNode`, `AndNode`, `OrNode`, `NotNode`) and `collect_datasets()`.
4. `parser.py` (**Implemented**): Recursive-descent parser (`RuleParser`, `parse_rule()`, `validate_rule_datasets()`) enforcing `NOT > AND > OR` precedence, right-recursive chained unary `NOT` (clarifying `NOT NOT x`), flat `dataset_reference` arguments in `ALL`/`ANY`/`AT_LEAST`, `ERR_GRAM_003` rejection of non-positive integer thresholds (`0`), and configurable `max_depth` (`DEFAULT_MAX_DEPTH = 128`).
5. `evaluator.py` (**Implemented**): Pure iterative strong Kleene ($K_3$) evaluator (`TruthValue`, `kleene_and`, `kleene_or`, `kleene_not`, `eval_all`, `eval_any`, `eval_at_least`, `evaluate_rule`, `dataset_state_to_truth_value`, `evaluate_config_rule`) producing immutable `RuleEvaluationResult` diagnostics without touching storage or run dispatch. Missing/absent dataset states map to `UNKNOWN`; `STATUS_READY` maps to `TRUE`; explicit failure states (`CORRUPTED`, `FAILED`) map to `FALSE`.

### 9.2 Backward-Compatible Configuration Policy & Proposed Dispatch Contract
- **Implemented Configuration Policy (`PipelineConfig` / `config_loader.py`):**
  - Legacy configurations (`condition_rule=None`, `trigger_condition="ALL"`) load and execute identically to baseline.
  - Optional `condition_rule` is parsed and validated against `required_datasets` at configuration construction/load time, storing the validated AST in `parsed_rule` and normalizing `trigger_condition="RULE"`.
  - Specifying a conflicting legacy `trigger_condition` (such as `"ALL"` or `"ANY"`) alongside `condition_rule` fails configuration validation explicitly rather than silently falling back to legacy `ALL`.
  - Passing a `condition_rule` configuration into legacy `evaluate_condition()` or `Orchestrator` raises `UnsupportedConditionError` before storage mutation or dispatch.
- **Proposed Trigger-Identity & Dispatch Contract for Next Runtime Integration Task:**
  1. **Satisfied Minimal Witness / Participating Versions (`ANY` & `AT_LEAST`):** A triggered run should record the canonical version map of the datasets that actually contributed `TRUE` to the satisfying evaluation (`participating_versions`), rather than hashing `"MISSING"` placeholders from uninvolved or optional branches, while excluding non-contributing `UNKNOWN` branches from trigger identity.
  2. **Quorum & Multi-Arrival Idempotency:** For `AT_LEAST(k, ...)` or `ANY(...)`, trigger keys must distinguish: (a) *first satisfaction* for a batch/version epoch vs. (b) *subsequent arrival* of remaining `UNKNOWN` branches in the same version epoch so that late arrival of a 3rd dataset after an `AT_LEAST(2, ...)` trigger returns the existing logical run idempotently rather than spawning duplicate executions; new downstream epochs (`v2`) trigger only when the evaluated expression re-satisfies over advanced versions.
  3. **`NOT` Eligibility & Invalidation:** Because missing datasets map to `UNKNOWN` and `NOT UNKNOWN == UNKNOWN`, negative guards (`NOT guard`) block execution when `guard=TRUE` (`FALSE`), remain waiting (`UNKNOWN`) while `guard` has never reported or is `MISSING`, and only satisfy (`TRUE`) when `guard` reaches an explicit non-active/cleared `FALSE` state (no trigger when state is merely absent).
  4. **Crash Recovery Reconstruction:** Recovery from disk state + run registry must recompute both the three-valued evaluation over persisted `DatasetState` and match against `RunRegistry` entries storing `(rule_hash, satisfied_dataset_versions)` so late arrivals prior to recovery cannot produce duplicate triggers or lose pending dispatches.

### 9.3 Semester Milestone Scheduling
- **Semester VII (Nov 3–6):** Design specification and truth-table verification (`reports/condition_rule_grammar_draft.md`).
- **Semester VII (Task 4):** Lexer, immutable AST, recursive-descent parser, and static dataset validation (`src/engine/grammar/`).
- **Semester VII (Task 5 — Current):** Strong Kleene three-valued evaluator (`evaluator.py`), `PipelineConfig.condition_rule` / `config_loader.py` validation, and pre-dispatch `Orchestrator` safety guards.
- **Semester VII Next / Capstone Extension:** Generalized `trigger_key` identity, runtime `Orchestrator.process()` wiring, freshness/partitions, Airflow DAG trigger integration, and Kafka event router.

