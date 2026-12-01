# Memory Campaign Report: {{SUBJECT}}

## 1. Summary

{{SUMMARY_NUMBERS}}

## 2. Overview

### 2.1 Purpose

{{PURPOSE}}

### 2.2 Object and scope boundary

Builds compared: {{PY_BUILD}} against {{GO_BUILD}}. Switched components: {{SWITCHED_COMPONENTS}}. Control components: {{CONTROL_COMPONENTS}}. Out of scope: {{OUT_OF_SCOPE}}.

### 2.3 Terms

PSS, USS, and RSS as defined in `PROTOCOL.md`. Python build keeps the five `RAY_ENABLE_GO_*` switches off; Go build enables the target node-component switches.

## 3. Test plan

### 3.1 Variable control

One variable moves per round: the implementation under measurement. Pinned: cluster manifests, node placement, load shape, sampler interval, and windows, all recorded in the batch provenance.

### 3.2 Metrics and their verdict roles

| Metric | Verdict role |
|---|---|
| PSS | Primary; cross-implementation savings are judged by PSS |
| USS | Secondary; strictest per-process private memory cost |
| RSS | Tertiary; explains shared and file-backed divergence |
| Container anonymous memory | Reconciliation between cgroup accounting and per-process USS sums |
| Timeline tail slope | Leak gate (G4, threshold <= 0.5 kB/min) |

### 3.3 Sampling protocol

Worker phases and head windows per `PROTOCOL.md`. Sampling interval {{SAMPLE_INTERVAL}} s, provenance {{PROVENANCE_PATH}}.

### 3.4 Process classification

{{CLASSIFICATION_NOTE}}

### 3.5 Campaign overview

| Round | Implementation | Repeat | Target | Evidence tag |
|---|---|---|---|---|
{{ROUND_ROWS}}

### 3.6 Load shape

{{LOAD_SHAPE}}

## 4. Environment

{{ENVIRONMENT}}

## 5. Worker results

### 5.1 Validity gates

{{WORKER_GATES}}

### 5.2 Steady-state comparison (standard table 1)

| Component | Metric | Python build | Go build | Absolute saving | Percent |
|---|---|---|---|---|---|
{{WORKER_DECLINE_ROWS}}

{{WORKER_BAR_FIGURE}}

### 5.3 Full phase data (standard table 2)

| Component | Phase | Metric | Python median (p95) | Go median (p95) |
|---|---|---|---|---|
{{WORKER_FULL_ROWS}}

### 5.4 Metric divergence analysis

{{WORKER_DIVERGENCE_ANALYSIS}}

### 5.5 Container reconciliation

{{WORKER_CONTAINER_ANALYSIS}}

### 5.6 Timeline under sustained load

{{WORKER_TIMELINE_FIGURE}}

{{WORKER_TIMELINE_ANALYSIS}}

## 6. Head results

### 6.1 Validity gates

{{HEAD_GATES}}

### 6.2 Steady-state comparison (standard table 1)

| Component | Metric | Python build | Go build | Absolute saving | Percent |
|---|---|---|---|---|---|
{{HEAD_DECLINE_ROWS}}

{{HEAD_BAR_FIGURE}}

{{SAVINGS_SUMMARY_FIGURE}}

{{HEAD_TIMELINE_FIGURE}}

### 6.3 Full window data (standard table 2)

| Component | Window | Metric | Python median (p95) | Go median (p95) |
|---|---|---|---|---|
{{HEAD_FULL_ROWS}}

### 6.4 Control components and load increment

{{HEAD_CONTROLS_FIGURE}}

{{HEAD_CONTAINER_FIGURE}}

{{HEAD_CONTROL_ANALYSIS}}

### 6.5 Component-reading caveats

{{HEAD_CAVEATS}}

### 6.6 Relation to worker numbers

{{WORKER_HEAD_RELATION}}

## 7. Cross-checks and batch comparison

{{CROSS_CHECKS}}

## 8. Anomalies, limitations, conclusions

### 8.1 Anomalies

| ID | Anomaly | Impact | Status |
|---|---|---|---|
{{ANOMALY_ROWS}}

### 8.2 Limitations

{{LIMITATIONS}}

### 8.3 Conclusions

{{CONCLUSIONS}}

## 9. Evidence index

| ID | Description | Path | Archival status |
|---|---|---|---|
{{EVIDENCE_ROWS}}
