# Ray 节点组件内存轻量化性能测试报告：{{SUBJECT}}

## 1. 摘要

{{SUMMARY_NUMBERS}}

## 2. 概述

### 2.1. 验证目的

{{PURPOSE}}

### 2.2. 验证对象与范围边界

对比构建：{{PY_BUILD}} 对 {{GO_BUILD}}。被切换组件：{{SWITCHED_COMPONENTS}}。对照组件（不参与收益判定）：{{CONTROL_COMPONENTS}}。明确排除项：{{OUT_OF_SCOPE}}。

### 2.3. 术语与缩略语

PSS、USS、RSS 口径定义见 `PROTOCOL.md`。Python 实现保持 `RAY_ENABLE_GO_*` 开关关闭；Go 实现开启目标节点组件开关。

## 3. 验证方式与测试方案

### 3.1. 变量控制

每轮仅改变唯一自变量（组件实现形态）。固定项包括镜像版本、集群配置、节点调度位置、负载形状、采样间隔与分析窗口，全部生效参数记录于批次溯源文件。

### 3.2. 指标与判定作用

| 指标 | 判定作用 |
|---|---|
| PSS（主指标） | 判定依据：逐组件内存收益按 PSS 判定 |
| USS（辅指标） | 判定依据（辅）：进程独占私有内存，G2 与 G3 门禁计算口径 |
| RSS（辅指标） | 判定依据（辅）：含全部共享页，用于解释指标口径差异 |
| 容器匿名内存 | 判定依据：cgroup 口径与逐进程 USS 合计对账 |
| 时序尾段斜率 | G4 泄漏门禁判定依据（阈值 <= 0.5 kB/min） |

### 3.3. 采样协议与门禁准则

worker 四相位与 head 三窗口定义见 `PROTOCOL.md`。采样间隔 {{SAMPLE_INTERVAL}} s，溯源路径 {{PROVENANCE_PATH}}。

### 3.4. 进程分类规则

{{CLASSIFICATION_NOTE}}

### 3.5. 采集轮次总览

| 轮次 | 实现形态 | 重复序号 | 采集目标 | 证据标识 |
|---|---|---|---|---|
{{ROUND_ROWS}}

### 3.6. 负载形状

{{LOAD_SHAPE}}

## 4. 验证环境

{{ENVIRONMENT}}

## 5. worker 节点验证结果与分析

### 5.1. 数据有效性门禁

{{WORKER_GATES}}

### 5.2. 稳态对比（标准表 1）

| 组件 | 指标 | Python 实现 | Go 实现 | 绝对节省 | 相对降幅 |
|---|---|---|---|---|---|
{{WORKER_DECLINE_ROWS}}

{{WORKER_BAR_FIGURE}}

### 5.3. 全相位明细（标准表 2）

| 组件 | 相位 | 指标 | Python 中位数 (p95) | Go 中位数 (p95) |
|---|---|---|---|---|
{{WORKER_FULL_ROWS}}

### 5.4. 三指标降幅差异分析

{{WORKER_DIVERGENCE_ANALYSIS}}

### 5.5. 容器匿名内存对账

{{WORKER_CONTAINER_ANALYSIS}}

### 5.6. 持续压力下的时序表现

{{WORKER_TIMELINE_FIGURE}}

{{WORKER_TIMELINE_ANALYSIS}}

## 6. head 节点验证结果与分析

### 6.1. 数据有效性门禁

{{HEAD_GATES}}

### 6.2. 负载稳态对比（标准表 1）

| 组件 | 指标 | Python 实现 | Go 实现 | 绝对节省 | 相对降幅 |
|---|---|---|---|---|---|
{{HEAD_DECLINE_ROWS}}

{{HEAD_BAR_FIGURE}}

{{SAVINGS_SUMMARY_FIGURE}}

{{HEAD_TIMELINE_FIGURE}}

### 6.3. 全窗口明细（标准表 2）

| 组件 | 窗口 | 指标 | Python 中位数 (p95) | Go 中位数 (p95) |
|---|---|---|---|---|
{{HEAD_FULL_ROWS}}

### 6.4. 对照组件与负载增量一致性

{{HEAD_CONTROLS_FIGURE}}

{{HEAD_CONTAINER_FIGURE}}

{{HEAD_CONTROL_ANALYSIS}}

### 6.5. 组件读数注意事项

{{HEAD_CAVEATS}}

### 6.6. head 与 worker 口径关系

{{WORKER_HEAD_RELATION}}

## 7. 交叉校验与批次对比

{{CROSS_CHECKS}}

## 8. 异常、局限与结论

### 8.1. 未定位异常清单

| 编号 | 异常 | 影响 | 状态 |
|---|---|---|---|
{{ANOMALY_ROWS}}

### 8.2. 局限

{{LIMITATIONS}}

### 8.3. 验证结论

{{CONCLUSIONS}}

## 9. 附件与证据索引

| 证据 ID | 说明 | 来源路径 | 归档状态 |
|---|---|---|---|
{{EVIDENCE_ROWS}}
