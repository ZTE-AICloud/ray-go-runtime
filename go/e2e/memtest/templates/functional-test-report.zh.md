# Ray Go Runtime 基本能力功能测试报告：{{SUBJECT}}

## 1. 概述

### 1.1. 文档信息

| 项 | 取值 |
|---|---|
| 文档状态 | {{DOC_STATUS}} |
| 生成时间 | {{GENERATED_AT}} |
| 批次标识 | {{BATCH}} |

### 1.2. 验证目的

{{PURPOSE}}。本轮不覆盖的范围：{{EXCLUSIONS}}，原因：{{EXCLUSION_REASONS}}。

### 1.3. 验证对象

版本或提交：{{COMMIT}}。能力面边界：{{SURFACE}}。显式排除项：{{SCOPE_EXCLUSIONS}}。

### 1.4. 依据文档

{{REFERENCES}}

### 1.5. 术语与缩略语

| 术语 | 说明 |
|---|---|
| Python 实现 / Go 实现 | 五个 `RAY_ENABLE_GO_*` 开关全关与全开（`RAY_ENABLE_GO_SETUP_WORKER` 对所有语言生效，两种实现下保持同一配置）的部署形态。 |
| 验证项 | 一个可独立判定的验证单元。 |
| 证据 | 归档的可复核材料，编号形如 `EV-01`。 |
| 缺陷 | 被测对象自身的问题，编号形如 `DEF001`。 |

## 2. 验证环境

### 2.1. 环境与硬件

{{OS_RUNTIME}}。环境限制：{{ENV_LIMITS}}。

### 2.2. 验证镜像

构建来源：{{SOURCE_TREE}}，构建方式：{{BUILD_METHOD}}。产物哈希校验：{{HASH_VERIFICATION}}。

### 2.3. 集群拓扑与部署形态

{{TOPOLOGY}}。就绪判定准则：{{READINESS}}。

### 2.4. 客户端执行位置

{{CLIENT_POSITION}}

### 2.5. 环境干扰因素

{{INTERFERENCE}}

## 3. 验证内容与方法

### 3.1. 验证项分组与清单

{{CASE_GROUP_TABLE}}

### 3.2. 判定口径

| 判定 | 定义 |
|---|---|
| PASS | 有执行证据，实际结果与预期一致，且无未关闭的阻碍性缺陷。 |
| PASS(受限) | 有执行证据，但受环境限制或覆盖范围小于验证项定义，需在结论中说明限制范围。 |
| FAIL | 有执行证据表明实际结果与预期不符，或存在未关闭的阻碍性缺陷。 |
| NOT-RUN | 未执行（缺执行证据）或证据不足以判定；既非通过，也非缺陷。 |

### 3.3. 验证与采集方式

{{COLLECTION_METHODS}}

## 4. 验证结果

### 4.1. 结果总表

| 验证项 | 分组 | 判定 | 结论摘要 |
|---|---|---|---|
{{CASE_ROWS}}

### 4.2. 结果统计

| 分组 | 验证项数 | PASS | PASS(受限) | FAIL | NOT-RUN |
|---|---|---|---|---|---|
{{GROUP_STATS_ROWS}}

通过率：共 {{TOTAL}} 项，通过 {{PASS_N}} 项，受限通过 {{LIMITED_N}} 项，失败 {{FAIL_N}} 项，未执行 {{NOTRUN_N}} 项；全量口径通过率为 {{RATE_ALL}}，剔除未执行项口径通过率为 {{RATE_EXECUTED}}。

{{FUNCTIONAL_SUMMARY_FIGURE}}

### 4.3. 与前序轮次及基线对比

{{BASELINE_STATEMENT}}

### 4.4. 分项详录

{{CASE_DETAILS}}

## 5. 缺陷记录

| 编号 | 现象 | 根因分析 | 修复措施 | 复验结论 | 定级 | 状态 | 证据 |
|---|---|---|---|---|---|---|---|
{{DEFECT_ROWS}}

## 6. 过程偏离与异常事件

| 编号 | 描述 | 影响 | 处理 |
|---|---|---|---|
{{DEVIATION_ROWS}}

## 7. 验证结论

### 7.1. 分面能力结论

{{FACET_CONCLUSIONS}}

### 7.2. 缺陷关闭情况汇总

{{DEFECT_CLOSURE}}

### 7.3. 遗留事项与建议

{{REMAINING_ITEMS}}

## 8. 附件与证据索引

| 证据 ID | 说明 | 来源路径 | 归档状态 |
|---|---|---|---|
{{EVIDENCE_ROWS}}
