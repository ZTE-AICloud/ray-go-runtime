# Functional Validation Report: {{SUBJECT}}

## 1. Overview

### 1.1 Document metadata

| Field | Value |
|---|---|
| Status | {{DOC_STATUS}} |
| Generated at | {{GENERATED_AT}} |
| Batch / Tag | {{BATCH}} |

### 1.2 Purpose

{{PURPOSE}}. Out of scope for this round: {{EXCLUSIONS}}, because {{EXCLUSION_REASONS}}.

### 1.3 Object under test

Version or commit: {{COMMIT}}. Capability surface: {{SURFACE}}. Explicitly out of scope: {{SCOPE_EXCLUSIONS}}.

### 1.4 Reference documents

{{REFERENCES}}

### 1.5 Terms

| Term | Definition |
|---|---|
| Python build / Go build | Deployment with the five `RAY_ENABLE_GO_*` switches off versus on (excluding `RAY_ENABLE_GO_SETUP_WORKER`, which applies to all worker languages). |
| PASS | Executed with evidence, matches expectation, and has no open blocking defect. |
| PASS(limited) | Executed with evidence, but environment or coverage restricts the claim. |
| FAIL | Executed with evidence contradicting expectation, or an open blocking defect exists. |
| NOT-RUN | Not executed or insufficient evidence to judge; neither a pass nor a defect. |

## 2. Environment

### 2.1 Hardware and runtime

{{OS_RUNTIME}}. Limits noted: {{ENV_LIMITS}}.

### 2.2 Images

Built from {{SOURCE_TREE}} with {{BUILD_METHOD}}. Package hashes verified: {{HASH_VERIFICATION}}.

### 2.3 Topology

{{TOPOLOGY}}. Readiness criteria: {{READINESS}}.

### 2.4 Client position

{{CLIENT_POSITION}}

### 2.5 Interference factors

{{INTERFERENCE}}

## 3. Content and method

### 3.1 Case groups

{{CASE_GROUP_TABLE}}

### 3.2 Verdict criteria

| Verdict | Definition |
|---|---|
| PASS | Executed with evidence, actual result matches expected, no open blocking defect. |
| PASS(limited) | Executed with evidence, coverage or environment restricted; scope stated in conclusions. |
| FAIL | Executed with evidence contradicting expected result, or open blocking defect. |
| NOT-RUN | Not executed or insufficient evidence; neither pass nor defect. |

### 3.3 Verification and collection methods

{{COLLECTION_METHODS}}

## 4. Results

### 4.1 Summary table

| Case | Group | Verdict | Conclusion summary |
|---|---|---|---|
{{CASE_ROWS}}

### 4.2 Statistics

| Group | Cases | PASS | PASS(limited) | FAIL | NOT-RUN |
|---|---|---|---|---|---|
{{GROUP_STATS_ROWS}}

Total {{TOTAL}}, PASS {{PASS_N}}, PASS(limited) {{LIMITED_N}}, FAIL {{FAIL_N}}, NOT-RUN {{NOTRUN_N}}. Both rates: {{RATE_ALL}} over all cases and {{RATE_EXECUTED}} over executed cases.

{{FUNCTIONAL_SUMMARY_FIGURE}}

### 4.3 Baseline comparison

{{BASELINE_STATEMENT}}

### 4.4 Per-case detail

{{CASE_DETAILS}}

## 5. Defects

| ID | Symptom | Root cause | Fix | Retest | Severity | Status | Evidence |
|---|---|---|---|---|---|---|---|
{{DEFECT_ROWS}}

## 6. Process deviations and anomalies

| ID | Description | Impact | Handling |
|---|---|---|---|
{{DEVIATION_ROWS}}

## 7. Conclusions

### 7.1 Capability surface conclusions

{{FACET_CONCLUSIONS}}

### 7.2 Defect closure summary

{{DEFECT_CLOSURE}}

### 7.3 Remaining items and recommendations

{{REMAINING_ITEMS}}

## 8. Evidence index

| ID | Description | Path | Archival status |
|---|---|---|---|
{{EVIDENCE_ROWS}}
