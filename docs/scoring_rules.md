# Scoring Rules: Risk Points and Levels (v1.3, Model B only)

**File location in the repo:** `docs/scoring_rules.md`  
**Master for:** risk signals, points, risk levels and `risk_reasons`. `spark/transformations/risk_scoring.py` must match this file.  
**Contract:** `docs/data_contract.md` v2.4, Section 7.  
**Implemented by:** Eid (Spark scoring).  
**Status:** Final. The team leader decided to protect new customers with a history-eligibility rule (Section 2). Open items are in Section 13.

This document defines the **one official scoring configuration: Model B**. (In the earlier two-model draft, Model B was the version without calls/SMS. It is now the only model.) There is no second scoring model, model-selection switch, or calls/SMS scoring variant. Every accepted customer in `customers_current_state` receives a non-negative integer `risk_score`, a `risk_level`, and a `risk_reasons` string. Rules are deterministic and use fixed thresholds; no model is trained and no population median is refreshed. Customers with under 3 months of tenure do not have a full 3-month history, so they are never scored High or Critical (Section 2).

The updated retrospective analysis uses the 174,405-customer population expected by contract v2.4. Churn labels are used only after scoring to evaluate the rules; they are never scoring inputs.

---

## 1. Ground rules

1. **Forbidden evaluation fields.** The scoring code must never read `customer_status`, `churn_label`, `churn_category`, `churn_reason`, `churn_score`, or `satisfaction_score`. These fields may be used only after scoring for retrospective evaluation. `churn_date` is not sent to Kafka under contract v2.4. `event_timestamp` is an ingestion timestamp and contributes no points.
2. **One official model.** Model B is the only scoring configuration defined in this document and in the Spark implementation. Do not add a second model, a model-selection switch, or separate calls/SMS scoring rules.
3. **Do not confuse call fields.** `customer_service_calls_1m` is an approved support-interaction signal. `calls_1m`, `calls_3m`, `sms_1m`, and `sms_3m` are excluded from scoring.
4. **Plain rules.** Every signal is a fixed `if` condition on one field or a documented combination of fields. The same input must always produce the same points.
5. **Floor at zero.** Some signals subtract points. `risk_score = max(0, sum of all applicable points)`.
6. **Null means no points.** A null behaviour trend (including a zero denominator) does not generate a data-drop score. A null trend is treated as no data-drop warning when determining the tenure/behaviour state.
7. **Score is not probability.** A score of 80 does not mean an 80% probability of churn. Risk levels are prioritization bands, not calibrated probabilities.
8. **No paperless-billing points.** `paperless_billing` is deliberately excluded from the official score.
9. **History eligibility.** Signals built on a 3-month window (`NO_PURCHASES_3M`, `DATA_DROP_*`, and the data-drop part of the behaviour state) are evaluated only for customers with `tenure_in_months >= 3`. See Section 2.

---

## 2. Inputs derived before scoring

| Name | Definition |
|---|---|
| `data_trend` | `data_usage_gb_1m / ((data_usage_gb_3m - data_usage_gb_1m) / 2)`. The three-month total includes the last month, so the denominator is the average usage in the preceding two months. `null` when the denominator is zero. |
| History eligible | `tenure_in_months >= 3`. Customers with 0, 1 or 2 months of tenure are **not** history eligible. |
| Data drop over 25% | `data_trend < 0.75` **and** history eligible |
| Data drop over 50% | `data_trend < 0.50` **and** history eligible |
| Data drop over 75% | `data_trend < 0.25` **and** history eligible |
| `many_calls` | `customer_service_calls_1m >= 2` |
| Tenure band | `0–6`, `7–12`, `13–24`, `25–48`, `49–72` months. A tenure of 0 belongs to `0–6`. |
| Behaviour state | **Severe:** `many_calls` and data drop over 50%. **Both:** `many_calls` and data drop over 25%, but not Severe. **One signal:** exactly one of `many_calls` or data drop over 25%. **Calm:** neither condition. Check Severe first, then Both, then One signal, then Calm. A null trend does not count as a data drop, and neither does any trend of a customer who is not history eligible. |

The trend is a comparison of aggregates inside one customer snapshot. It is not a sequence of dated monthly events and must not be described as a fully observed customer history.

### New customers (history eligibility)

The team leader decided that new joiners must not be flagged as high churn risk because of signals they have not had time to show. The 3-month signals compare the last month with the two months before it, and count purchases over 3 months. A customer with under 3 months of tenure does not have that history, so for these customers:

- `NO_PURCHASES_3M` gives 0 points.
- `DATA_DROP_25`, `DATA_DROP_50` and `DATA_DROP_75` give 0 points, and no data drop counts in the behaviour state.
- Signals that do not need a 3-month window still apply: `customer_service_calls_1m`, contract, Offer E, referrals, premium support, and the tenure/behaviour points (using service calls only).

Result: a customer with under 3 months of tenure can score **at most 55** (Support 25 + Month-to-Month 5 + Offer E 10 + One-signal tenure points 15), so such a customer is never High or Critical. At 3 months or more, all rules apply as before.

**Cost, stated plainly:** this lowers agreement with the churn labels, because in this file the dropped signals are strongly associated with churn even at 1 to 2 months of tenure (customers under 3 months with a usage drop over 25% churn at 97.82%; with zero purchases, 97.30%). The team accepted that cost to avoid flagging new customers on an incomplete history. See Section 10.4.

---

## 3. Official scoring signals and points

Signals inside a tier are exclusive: only the highest matching tier counts.

| Code | Group | Condition | Points |
|---|---|---|---:|
| `CS_2`, `CS_3`, `CS_4`, `CS_5P` | Support | `customer_service_calls_1m` = 2 / 3 / 4 / 5 or more | +10 / +15 / +20 / +25 |
| `NO_PURCHASES_3M` | Engagement | `purchases_3m = 0` **and** history eligible | +20 |
| `DATA_DROP_25` | Engagement | history eligible, `data_trend < 0.75` and `data_trend >= 0.50` | +15 |
| `DATA_DROP_50` | Engagement | history eligible, `data_trend < 0.50` and `data_trend >= 0.25` | +20 |
| `DATA_DROP_75` | Engagement | history eligible, `data_trend < 0.25` | +30 |
| `CONTRACT_M2M` | Commercial | `contract = "Month-to-Month"` | +5 |
| `OFFER_E` | Commercial | `offer = "Offer E"` | +10 |
| `TENURE_BEH` | Tenure/interaction | Table in Section 4 | -10 to +35 |
| `REFERRALS_4P` | Protective | `number_of_referrals >= 4` | -20 |
| `TECH_SUPPORT_M2M` | Protective | `premium_tech_support = "Yes"` **and** `contract = "Month-to-Month"` | -10 |

For `customer_service_calls_1m` values of 0 or 1, the Support group adds 0 points. `purchases_3m > 0` adds 0 points. Values in data-drop tiers are mutually exclusive; do not add +15, +20 and +30 together.

### Why each signal exists

All figures are observed churn rates on the 174,405 accepted customers (Section 10). They are associations in this file, not proven causes.

- **Customer-service calls (Support).** Churn rises steeply with calls in the last month: 6.94% at 0 calls, 16.53% at 1, 34.44% at 2, 58.12% at 3, 78.06% at 4 and 92.54% at 5 or more. The points follow that slope: +10, +15, +20, +25.
- **No purchases in 3 months (Engagement).** See Section 8. It is a strong but suspicious signal, so it is kept as provisional. It applies only to customers with a full 3-month window.
- **Data usage drop (Engagement).** This is the main usage signal, and it is what the score should rely on most. Among history-eligible customers (3 months or more), a drop of 25% to 50% covers 17,528 customers (88.77% churned), 50% to 75% covers 3,023 (99.93%), and over 75% covers only 19 (100%). The 25% tier exists so the 17,528 customers in the first group do not score 0 on usage. Only the decline is scored, never the absolute amount: a heavy month (for example 200 GB) earns no points by itself.
- **Month-to-Month contract (Commercial).** Deliberately low at +5. The contract alone is a weak reason to leave: history-eligible Month-to-Month customers who otherwise look calm (at most 1 service call, some purchases, no data drop over 25%) churn at 8.18%, against 45.53% for all Month-to-Month customers. Most of the contract gap is already explained by the behaviour signals.
- **Offer E (Commercial).** Offer E churns at 52.61%, against 26.87% with no offer, 7.14% for Offer A and 12.24% for Offer B. Offers C (23.75%) and D (26.68%) are close to having no offer, so they get no points. Offer E is mostly given to Month-to-Month customers (17,625 of 19,689). Inside that group it churns at 58.2% against 45.8% with no offer, so it adds about 12 percentage points on top of the contract. That is why it gets +10 and not more. The file has no offer price or end date, so the reason Offer E is worse is not known.
- **Tenure and behaviour.** See Section 4.
- **Four or more referrals (Protective).** Churn is 3.43% for 4 or more referrals, against 32.33% for none. The gap holds in every contract type (Section 10.1). One to three referrals do not help (35.73%), so they get no credit.
- **Premium tech support (Protective).** See the next subsection.

### Why the premium-tech-support credit applies to Month-to-Month only

The comparison must use **internet customers only**, because customers without internet cannot have the add-on and churn less for other reasons. Among internet customers:

| Contract | With premium tech support | Without premium tech support |
|---|---:|---:|
| Month-to-Month | 32.44% (15,509 customers) | 54.51% (60,961 customers) |
| One Year | 13.11% (14,062) | 13.43% (15,433) |
| Two Year | 3.54% (21,018) | 3.65% (9,519) |

Premium support lowers churn clearly for Month-to-Month customers and makes no practical difference on One Year or Two Year contracts. The -10 credit is therefore applied **only** when `premium_tech_support = "Yes"` and the contract is Month-to-Month. It is not a general credit for every customer with premium support. This is an observed association, not proof that the add-on causes lower churn.

### Why paperless billing is not scored

`paperless_billing` is excluded from the official scoring rules. It is a billing preference rather than a sufficiently actionable retention signal for this version. No points are assigned for either Yes or No.

---

## 4. Tenure combined with behaviour

The same behaviour is more concerning for a newer customer. The table gives the `TENURE_BEH` interaction points and replaces any separate tenure-only points.

| Tenure band | Calm | One signal | Both | Severe |
|---|---:|---:|---:|---:|
| 0–6 months | +5 | +15 | +25 | +35 |
| 7–12 months | 0 | +10 | +20 | +25 |
| 13–24 months | 0 | +5 | +15 | +20 |
| 25–48 months | -5 | 0 | +10 | +15 |
| 49–72 months | -10 | 0 | +5 | +10 |

**Important interaction note:** `TENURE_BEH` is added on top of the Support and data-drop signals in Section 3. It deliberately reuses the same support-call and usage-drop conditions to add an interaction uplift or reduction based on tenure. It is therefore **not independent evidence**. The score is a transparent prioritization heuristic, not a statistical probability. Keep this interaction only as an explicit design choice; do not describe the three contributions as three unrelated signals.

The behaviour state follows the history-eligibility rule of Section 2 (for customers under 3 months, only service calls count). The current v2.4 data supports the direction of the interaction. For Calm customers, observed churn was 24.4% in the 0–6 month band and 1.8% in the 49–72 month band. For One signal, it was 73.5% and 16.5%, respectively. When both signals were present, it was 99.0% and 89.1%; for Severe it was 100.0% and 99.7%. Behaviour states across all 174,405 customers: Calm 103,349; One signal 57,085; Both 11,762; Severe 2,209.

---

## 5. Total score and theoretical maximum

The score is:

`risk_score = max(0, support_points + purchase_points + data_drop_points + contract_points + offer_points + tenure_behaviour_points + referral_points + tech_support_points)`

The theoretical maximum is **125 points**: Support 25 + no purchases 20 + data drop 30 + Month-to-Month 5 + Offer E 10 + Severe tenure/behaviour 35. Protective signals can only reduce the score. The highest score observed in the v2.4 accepted population was 115. Customers under 3 months of tenure can score at most 55.

---

## 6. Risk levels

| `risk_level` | Score |
|---|---:|
| `critical` | 80 or more |
| `high` | 60 to 79 |
| `medium` | 30 to 59 |
| `low` | 0 to 29 |

Customers with a score of **60 or more** are flagged for retention attention. Critical customers receive the highest priority. These thresholds are the team's operating thresholds; they do not represent churn probabilities.

---

## 7. `risk_reasons` format

Include the triggered signal codes and their signed points in this order: Support, Engagement, Commercial, Tenure, Protective. Separate entries with semicolons. Signals that contribute zero points are omitted. An empty string means no signal fired.

Example:

`CS_5P(+25);NO_PURCHASES_3M(+20);DATA_DROP_50(+20);CONTRACT_M2M(+5);TENURE_BEH(+35);TECH_SUPPORT_M2M(-10)`

Negative signals use the same format, for example `REFERRALS_4P(-20)`. The reason string must describe the actual applied rules, including the conditional premium-support rule.

---

## 8. Purchases feature experiment and decision

The team requested an experiment to measure the effect of `NO_PURCHASES_3M`. The experiment recomputed the **same official Model B scoring rules** twice on the v2.4 population: once with the +20 signal and once with that one signal ablated (set to zero). This is an evaluation diagnostic, not a second production model. The official score retains the +20 signal for now.

### 8.1 Relationship in the raw accepted population

| `purchases_3m` group | Customers | Churned customers | Observed churn rate |
|---|---:|---:|---:|
| 0 purchases | 15,298 | 13,888 | 90.78% |
| More than 0 | 159,107 | 32,157 | 20.21% |

Zero purchases is a strong association in this file. It remains high after dividing customers by tenure and by the combined behaviour state:

| Segment | Zero purchases | More than 0 purchases |
|---|---:|---:|
| Tenure 0–6 months | 96.62% churn (6,038 customers) | 43.17% (30,971) |
| Tenure 7–12 months | 93.94% (1,997) | 27.94% (15,411) |
| Tenure 13–24 months | 92.16% (2,333) | 22.70% (23,050) |
| Tenure 25–48 months | 87.27% (2,836) | 15.03% (36,626) |
| Tenure 49–72 months | 74.16% (2,094) | 7.05% (53,049) |
| Calm behaviour state | 69.28% (3,418) | 5.48% (99,931) |
| One signal | 95.46% (7,834) | 35.02% (49,251) |
| Both | 99.88% (3,381) | 94.15% (8,381) |
| Severe | 100.00% (665) | 99.94% (1,544) |

The relationship persists within tenure and behaviour groups, so it is not explained solely by those two factors. However, its strength is suspicious: zero purchases may be closely tied to how the dataset's final churn labels were generated. The file alone cannot prove the cause or establish that this feature would predict a future cancellation.

These associations are measured on all customers. Among the 3,375 customers with under 3 months of tenure and zero purchases, 97.30% churned, but they receive no points because they do not have a full 3-month window (Section 2). The 11,923 history-eligible customers with zero purchases churned at 88.94%.

### 8.2 Effect on the score and risk levels

Both columns apply the history-eligibility rule of Section 2. The only difference is whether `NO_PURCHASES_3M` contributes +20. All other Model B rules, including the conditional premium-support credit, are identical.

| Risk level | Without purchase points | With `NO_PURCHASES_3M` +20 |
|---|---:|---:|
| Low | 142,102 (81.48%); 12.83% churn | 138,581 (79.46%); 10.81% churn |
| Medium | 27,929 (16.01%); 84.02% churn | 28,352 (16.26%); 83.30% churn |
| High | 3,915 (2.24%); 99.49% churn | 5,827 (3.34%); 99.49% churn |
| Critical | 459 (0.26%); 100.00% churn | 1,645 (0.94%); 100.00% churn |

| Evaluation cut | Without purchase points | With +20 purchase points |
|---|---:|---:|
| Score >=60: customers flagged | 4,374 (2.51%) | 7,472 (4.28%) |
| Score >=60: precision | 99.54% | 99.60% |
| Score >=60: recall | 9.46% | 16.16% |
| Score >=30: customers flagged | 32,303 (18.52%) | 35,824 (20.54%) |
| Score >=30: precision | 86.12% | 86.70% |
| Score >=30: recall | 60.42% | 67.45% |

At the High-or-Critical cutoff (60+), adding the purchase signal flags 3,098 more customers, including 3,088 additional churn-labelled customers and 10 additional non-churn-labelled customers. Recall increases by 6.70 percentage points while precision remains effectively unchanged (99.54% before, 99.60% after). At Medium-or-higher (30+), recall increases by 7.03 percentage points and precision increases by 0.58 percentage points.

### 8.3 Weight sensitivity

| `NO_PURCHASES_3M` points | Score >=60 flagged | Precision | Recall |
|---:|---:|---:|---:|
| 0 | 4,374 | 99.54% | 9.46% |
| 10 | 5,704 | 99.65% | 12.34% |
| 15 | 6,609 | 99.62% | 14.30% |
| 20 | 7,472 | 99.60% | 16.16% |

### 8.4 Decision

**Keep `NO_PURCHASES_3M = +20` in the one official Model B score for this project version, marked as a high-impact, provisional signal.**

The reason is not the gain in recall. Precision is about 99.5% with or without the signal, and recall would also rise if any other label-linked field were added (satisfaction would do the same), so recall alone cannot justify a feature. The reasons are:

- Zero purchases stays strongly associated with churn **inside every tenure band and every behaviour state** (Section 8.1), so it is not just a copy of the other signals.
- It is a behaviour field that is not on the forbidden list of Section 1.
- Its effect is visible and bounded: at +20 it moves about 3,098 customers into High or Critical (Section 8.2), and the weights tested in Section 8.3 show how the result changes.

The risks are equally clear. Zero purchases is close to a label on its own (69.28% churn even among Calm customers, 100% among Severe), and the file cannot show why. Therefore:

- Always show the with-signal and without-signal figures of Section 8.2 in the evaluation report.
- Do not claim the resulting metrics prove future predictive performance.
- Re-evaluate the signal if the source dataset changes or if genuine time-ordered customer snapshots become available.

---

## 9. Other features deliberately not scored

| Field | Decision and reason |
|---|---|
| `calls_1m`, `calls_3m`, `sms_1m`, `sms_3m` | Excluded from the sole Model B score because they are unusually strongly associated with the final labels. No direct calls/SMS score term is implemented. |
| `customer_service_calls_3m` | Not separately scored because Support uses `customer_service_calls_1m`; the three-month total overlaps with the same activity. |
| Absolute data usage (`data_usage_gb_1m` on its own) | Not scored. A heavy month is not a churn signal, and the file has no usage above 131.51 GB, so no churn rate can be estimated for extreme usage. Only a decline against the customer's own earlier usage is scored. |
| `satisfaction_score` | Evaluation only and forbidden to scoring. Its 1–2 values separate the final labels almost perfectly, which makes it an especially concerning leakage candidate. There is no optional satisfaction scoring group in this version. |
| `paperless_billing` | Removed from scoring by team decision. No points for either value. |
| `total_extra_data_charges` | Excluded after checking the accepted population. Among internet users, the churn rate was 31.58% with zero extra-data charges and 32.50% with positive charges. Within Month-to-Month internet users, it was 50.10% with zero charges and 49.57% with positive charges. Of 945 churners whose recorded reason was Extra data charges, 129 had a positive `total_extra_data_charges` value. The field does not provide a convincing independent signal for this score. |
| `monthly_charge` | Excluded because the file has one current charge and no previous monthly charge from which to calculate a decrease. |
| `total_charges`, `total_revenue` | Excluded because `total_charges` follows `monthly_charge × tenure_in_months` within the contract tolerance, and `total_revenue` is derived from charges, refunds and add-on charges. They largely repeat existing information. |
| `internet_type` | Excluded by team decision; it is not treated as an actionable individual risk signal. |
| `age`, payment method, Offers A–D | No points in this version because the current evidence does not justify another independent scoring rule. |

---

## 10. Results on the contract v2.4 population

All results below include the history-eligibility rule, are retrospective, and use the **174,405** accepted unique customers expected in `customers_current_state`: 117,194 Stayed, 46,045 Churned and 11,166 Joined. The churn-label share is 26.40% in this population.

### 10.1 Behaviour evidence

| Signal group | v2.4 measurement |
|---|---|
| Customer-service calls, 0 | 6.94% observed churn |
| Customer-service calls, 1 | 16.53% |
| Customer-service calls, 2 | 34.44% |
| Customer-service calls, 3 | 58.12% |
| Customer-service calls, 4 | 78.06% |
| Customer-service calls, 5+ | 92.54% |
| Data usage drop 25–50% (history eligible) | 17,528 customers; 88.77% observed churn |
| Data usage drop 50–75% (history eligible) | 3,023 customers; 99.93% |
| Data usage drop >75% (history eligible) | 19 customers; 100.00% |
| Month-to-Month contract | 45.53% observed churn |
| One Year contract | 10.78% |
| Two Year contract | 2.64% |
| Offer E | 52.61% observed churn |
| Offer A | 7.14% |
| Offer B | 12.24% |
| Offer C | 23.75% |
| Offer D | 26.68% |
| No offer | 26.87% |
| Referrals 0 | 32.33% observed churn |
| Referrals 1–3 | 35.73% |
| Referrals 4+ | 3.43% |

For customers with 4+ referrals, observed churn was lower in each contract type: Month-to-Month 9.84% versus 50.70% for 0–3 referrals; One Year 1.95% versus 14.23%; Two Year 0.35% versus 4.12%. This supports the protective referral credit as a descriptive signal.

### 10.2 Official Model B score distribution

| Level | Customers | Share | Observed churn rate |
|---|---:|---:|---:|
| Critical | 1,645 | 0.94% | 100.00% |
| High | 5,827 | 3.34% | 99.49% |
| Medium | 28,352 | 16.26% | 83.30% |
| Low | 138,581 | 79.46% | 10.81% |

Customer status by score level:

| Level | Churned | Joined | Stayed |
|---|---:|---:|---:|
| Low | 14,987 | 9,025 | 114,569 |
| Medium | 23,616 | 2,133 | 2,603 |
| High | 5,797 | 8 | 22 |
| Critical | 1,645 | 0 | 0 |

### 10.3 Threshold metrics

| Flag threshold | Customers flagged | Precision | Recall |
|---|---:|---:|---:|
| High or Critical: score >=60 | 7,472 (4.28%) | 99.60% | 16.16% |
| Medium or above: score >=30 | 35,824 (20.54%) | 86.70% | 67.45% |
| Critical: score >=80 | 1,645 (0.94%) | 100.00% | 3.57% |

These unusually strong retrospective results are not evidence of future churn prediction. The input file contains one final-state row per customer, while the churn label is already present in that same row. The dataset does not provide time-ordered prior snapshots and future outcomes. In particular, the strong zero-purchase association and usage-drop separation may reflect label-dependent data generation or other leakage. Report these metrics as agreement with existing labels only.

### 10.4 Effect of the new-customer rule

| Measure | Before the rule | With the rule (v1.3) |
|---|---:|---:|
| Customers under 3 months of tenure | 19,399 (observed churn 56.28%; 7,268 of them `Joined`) | same |
| Of those, scored High or Critical | 4,215 (4,192 churn-labelled) | **0** (maximum score 55) |
| Of those, Medium / Low | not reported | 8,911 / 10,488 |
| `Joined` customers scored 60+ | 30 | 8 (all with 3 to 5 months of tenure) |
| `Joined` customers scored 30+ | 2,247 (20.12%) | 2,141 (19.17%) |
| Score >=60 recall | 25.27% | 16.16% |
| Score >=30 recall | 72.15% | 67.45% |

Reading this table:

- The rule does what it was meant to do: no customer with under 3 months of tenure is High or Critical, and only 8 `Joined` customers (those with 3 to 5 months of tenure and a full history) remain at 60+.
- The price is lower agreement with the labels: the 4,215 customers previously flagged at 60+ were 99.5% churn-labelled. They now score Medium (3,932) or Low (283). This is expected and accepted.
- `Joined` customers still appear at Medium (2,133 customers). Medium means "watch", not "high churn risk". Their `No` label only reflects the quarter's status and says nothing about what they will do later.
- There is a step at 3 months: a customer at tenure 2 and the same customer at tenure 3 can score very differently. This is by design, because the window becomes complete.

---

## 11. Implementation notes for Eid

- Implement only the rules in this document. There is no model switch or second score.
- Compute `history_eligible = tenure_in_months >= 3` first. Set `data_drop_eligible_trend = data_trend` when eligible and null otherwise, and use it for both the data-drop points and the behaviour state.
- Compute `data_trend` with the zero-denominator guard before scoring. A null trend gives no data-drop points and is treated as no drop when determining the behaviour state.
- Use one exclusive `when/otherwise` chain for the Support tiers and one for the data-drop tiers so only the highest matching tier fires.
- Compute `TENURE_BEH` from the documented behaviour-state precedence: Severe, Both, One signal, Calm.
- Apply `TECH_SUPPORT_M2M` only when both conditions are true: `premium_tech_support = "Yes"` and `contract = "Month-to-Month"`. Premium support on One Year or Two Year contracts gives no credit.
- Apply `NO_PURCHASES_3M` when `purchases_3m == 0` **and** `history_eligible`, and only then. The +20 signal is part of the official score.
- Apply referral and premium-support credits as negative points, then floor the final sum at zero.
- `risk_score = greatest(lit(0), sum_of_signal_points)`.
- Build `risk_reasons` using the codes and signed points in Section 7, in the required order. Omit signals with zero points.
- Add a test that fails if `risk_scoring.py` reads any of the six forbidden evaluation fields.
- Add boundary tests for `data_trend` values 0.75, 0.50 and 0.25; each must follow the strict `<` thresholds in Sections 2 and 3.
- Add tests for the conditional tech-support credit: Month-to-Month + Yes = -10; Month-to-Month + No = 0; One Year + Yes = 0; Two Year + Yes = 0.
- Add tests for `purchases_3m = 0` (+20 at tenure 3 or more, 0 at tenure 0, 1 and 2) and `purchases_3m > 0` (0).
- Add boundary tests for tenure 2 and tenure 3: at tenure 2 a data drop of 60% gives 0 data-drop points and the state ignores it; at tenure 3 the same input gives the full points.
- Add a property test: no customer with `tenure_in_months <= 2` ever scores above 55 or reaches `high` or `critical`.
- Add golden tests for score floor, exclusive tiers and risk-level boundaries 29/30, 59/60 and 79/80.

---

## 12. Golden test cases

The following sample customers are in the accepted v2.4 population. Expected signals and scores are for the sole official Model B rules, including `NO_PURCHASES_3M`, the conditional premium-support credit and the history-eligibility rule.

| `customer_id` | Signals that fire | Expected score |
|---|---|---:|
| `C000000023` | `CS_5P` (+25), `DATA_DROP_50` (+20; trend 0.466), `CONTRACT_M2M` (+5), `TENURE_BEH` (+35; 3 months, eligible, Severe) | 85 |
| `C000000000` | `CS_4` (+20), `CONTRACT_M2M` (+5), `TENURE_BEH` (+10; 7 months, One signal), `TECH_SUPPORT_M2M` (-10); trend 1.414, so no data drop | 25 |
| `C000000026` | `CS_4` (+20), `NO_PURCHASES_3M` (+20), `CONTRACT_M2M` (+5), `TENURE_BEH` (+5; 13 months, One signal); trend 0.874 | 50 |
| `C000000035` | `CS_3` (+15), `CONTRACT_M2M` (+5), `TENURE_BEH` (0; 43 months, One signal) | 20 |
| `C000000001` | `CONTRACT_M2M` (+5), `TENURE_BEH` (-5; 34 months, Calm) | 0 |
| `C000000005` | `TENURE_BEH` (-5; 31 months, Calm), `REFERRALS_4P` (-20); score floored at zero | 0 |
| `C000000007` | New customer (2 months, `Joined`): `CONTRACT_M2M` (+5), `OFFER_E` (+10), `TENURE_BEH` (+5; Calm) | 20 |
| `C000000031` | New customer (1 month): `CS_2` (+10), `CONTRACT_M2M` (+5), `TENURE_BEH` (+15; One signal, calls only). Trend 0.726 is ignored (not eligible). Without the rule this customer would score 55. | 30 |
| `C000000032` | New customer (2 months): `CS_3` (+15), `CONTRACT_M2M` (+5), `OFFER_E` (+10), `TENURE_BEH` (+15; One signal). Trend 0.669 is ignored. Without the rule this customer would score 70 (High). | 45 |
| `C000000039` | New customer (0 months): `TENURE_BEH` (+5; Calm), `REFERRALS_4P` (-20); floored at zero | 0 |

---

## 13. Open items and change log

### Open items

1. Team leader to approve the conditional `TECH_SUPPORT_M2M` rule.
2. Team leader to approve retaining `NO_PURCHASES_3M = +20` as a provisional high-impact signal, with the with/without evidence in Section 8 kept in the evaluation report.
3. Team to acknowledge that `TENURE_BEH` is an intentional interaction adjustment that reuses the call and data-drop inputs already scored separately.
4. Re-run the profile and all evaluation metrics whenever the raw CSV export or contract validation population changes.
5. Keep `README.md` and `docs/data_contract.md` Section 7 aligned with this file: one official score, no calls/SMS scoring, no model switch, and the history-eligibility rule for customers under 3 months.
6. Re-evaluate the 3-month threshold if the source ever provides time-ordered customer snapshots.

### Change log

| Date | Version | Change |
|---|---|---|
| 2026-12-01 | v1.0 | Initial team draft with two scoring configurations, optional satisfaction, and contract v2.3 population measurements. |
| 2026-12-02 | v1.1 | Kept one official Model B scoring configuration; removed the alternative configuration, direct calls/SMS scoring rules and switches; updated all analysis to the v2.4 accepted population (174,405); changed premium-tech-support credit to Month-to-Month customers only; removed paperless billing; ran the `NO_PURCHASES_3M` ablation and weight-sensitivity experiment; documented the interaction nature of `TENURE_BEH`. |
| 2026-12-02 | v1.2 | Restored the "why each signal exists" section (service calls, usage drop, Month-to-Month weight, Offer E, referrals). Corrected the premium-support comparison to internet customers only (Month-to-Month 32.44% against 54.51%; no difference on One Year and Two Year). Reworded the purchases decision so it no longer rests on the recall gain. Named Model B in the introduction. |
| 2026-12-02 | v1.3 | Leader decision: history-eligibility rule. Customers with under 3 months of tenure get no `NO_PURCHASES_3M` or `DATA_DROP_*` points and no data drop in the behaviour state, so they score at most 55 and are never High or Critical. Did not reduce `TENURE_BEH` (75% weight rejected: it removed 3,680 churn-labelled customers from 60+ to spare 20 `Joined`). Recomputed all results, the purchases experiment, golden tests (new cases for tenure under 3 months), and the implementation tests. Added "absolute usage is not scored". |
