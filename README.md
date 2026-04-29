# 🔧 云原生多 Agent 智能故障诊断系统

> **Cloud-Native Multi-Agent Intelligent Fault Diagnosis System**
>
> 基于多 Agent 协作、长链推理与投票决策机制的云原生环境（K8s/微服务）故障根因分析系统。

---

## 📋 项目概述

本项目构建了一套面向云原生环境的**多 Agent 智能故障诊断系统**，通过模拟真实生产环境中的告警、日志、指标和拓扑数据，实现自动化故障根因定位与修复建议生成。

### 核心能力

| 能力 | 描述 |
|------|------|
| 🎯 **多 Agent 协作** | 4 个独立 Agent 并行分析，覆盖日志、指标、历史案例、拓扑四个维度 |
| 🧠 **长链推理** | 从告警触发 → 数据采集 → 模式匹配 → 关联分析 → 假设验证 → 根因确认 |
| 🗳️ **投票决策机制** | 加权投票 + 一致性校验，避免单点判断偏差 |
| ⚡ **实时诊断** | 模拟真实故障场景，端到端诊断流程 < 3 秒 |
| 📊 **可观测性** | 完整推理链透明输出，每个决策都有证据支撑 |

---

## 🏗️ 系统架构

```
┌─────────────────────────────────────────────────────────────┐
│                        告警触发层                            │
│              (模拟 Prometheus / 企业监控告警)                  │
└──────────────────────┬──────────────────────────────────────┘
                       │
                       ▼
┌─────────────────────────────────────────────────────────────┐
│                      数据采集层 (并行)                         │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────────────┐  │
│  │  日志数据    │  │  时序指标    │  │   服务拓扑 + 历史案例  │  │
│  │  ~20 条/告警 │  │  ~30 点/告警 │  │   K8s 依赖关系图谱    │  │
│  └─────────────┘  └─────────────┘  └─────────────────────┘  │
└──────────────────────┬──────────────────────────────────────┘
                       │
                       ▼
┌─────────────────────────────────────────────────────────────┐
│                     多 Agent 分析层 (并行)                     │
│                                                             │
│  ┌──────────────────┐    ┌──────────────────────────────┐  │
│  │ LogAnalysisAgent │    │ MetricsCorrelationAgent      │  │
│  │ 日志模式匹配 Agent │    │ 时序指标异常检测 Agent        │  │
│  │ • 正则匹配异常模式  │    │ • 指标特征提取               │  │
│  │ • 错误日志聚类     │    │ • 趋势分析 + 异常检测         │  │
│  │ • 级联故障识别     │    │ • 多指标关联推理              │  │
│  └────────┬─────────┘    └──────────────┬─────────────────┘  │
│           │                              │                    │
│  ┌────────▼─────────┐    ┌──────────────▼─────────────────┐  │
│  │ KnowledgeGraphAgent│   │ TopologyAgent                  │  │
│  │ 知识图谱检索 Agent  │   │ 服务拓扑分析 Agent              │  │
│  │ • 历史案例相似度计算 │   │ • 依赖路径分析                 │  │
│  │ • 症状模式匹配      │   │ • 级联影响范围评估              │  │
│  │ • 解决方案推荐      │   │ • 关键路径识别                 │  │
│  └────────┬─────────┘    └──────────────┬─────────────────┘  │
│           │                              │                    │
└───────────┼──────────────────────────────┼────────────────────┘
            │                              │
            └──────────────┬───────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────┐
│                    根因推理引擎 (RootCauseAgent)               │
│                                                             │
│  ┌───────────────────────────────────────────────────────┐  │
│  │              加权投票决策机制                            │  │
│  │  • LogAnalysisAgent      权重: 0.25                    │  │
│  │  • MetricsCorrelationAgent 权重: 0.30 (最高, 指标最客观) │  │
│  │  • KnowledgeGraphAgent   权重: 0.25                    │  │
│  │  • TopologyAgent         权重: 0.20                    │  │
│  └───────────────────────────────────────────────────────┘  │
│                           │                                 │
│                           ▼                                 │
│  ┌───────────────────────────────────────────────────────┐  │
│  │              长链推理 (Long-chain Reasoning)            │  │
│  │  1. 告警触发 → 2. 并行采集 → 3. Agent 独立分析          │  │
│  │  4. 加权投票 → 5. 一致性验证 → 6. 深度推理(如需)         │  │
│  │  7. 根因确认 → 8. 置信度评估                             │  │
│  └───────────────────────────────────────────────────────┘  │
└──────────────────────────┬──────────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────┐
│                   修复建议生成 (RemediationAgent)              │
│                                                             │
│  • 立即执行 (P0): 滚动重启、扩容、切换备用                   │
│  • 短期修复 (P1): 代码修复、配置优化、熔断策略               │
│  • 长期优化: 架构改进、自动化、混沌工程                      │
└─────────────────────────────────────────────────────────────┘
```

---

## 🚀 快速开始

### 环境要求

- Python 3.8+
- 无第三方依赖（纯标准库实现）

### 运行诊断系统

```bash
# 克隆项目后，直接运行
python cloud_native_diagnosis_system.py
```

### 预期输出

系统将自动执行 3 个故障场景演示：

1. **Java 服务内存泄漏** (`MEMORY_LEAK`)
2. **数据库连接池耗尽** (`DB_CONNECTION_POOL_EXHAUSTED`)
3. **Redis 缓存集群故障** (`CACHE_FAILURE`)

每个场景包含完整的诊断流程输出，最终生成 JSON 格式的诊断报告。

---

## 📁 项目结构

```
cloud_native_diagnosis_system.py    # 完整系统代码（单文件，可直接运行）
├── 数据模型层
│   ├── Alert                        # 告警事件模型
│   ├── LogEntry                     # 日志条目模型
│   ├── MetricPoint                  # 时序指标点模型
│   ├── ServiceNode                  # 服务拓扑节点
│   ├── DiagnosisResult              # 诊断结果模型
│   └── HistoricalCase               # 历史故障案例
│
├── 模拟数据生成器 (MockDataGenerator)
│   ├── 服务拓扑构建 (12 个微服务)
│   ├── 历史案例库 (5 类常见故障)
│   ├── 告警生成器
│   ├── 日志生成器 (含异常模式注入)
│   └── 指标生成器 (含趋势模拟)
│
├── Agent 层
│   ├── BaseAgent                    # Agent 抽象基类
│   ├── LogAnalysisAgent             # 日志分析 Agent
│   ├── MetricsCorrelationAgent      # 指标关联 Agent
│   ├── KnowledgeGraphAgent          # 知识图谱 Agent
│   ├── TopologyAgent                # 拓扑分析 Agent
│   ├── RootCauseAgent               # 根因推理 Agent (核心)
│   └── RemediationAgent             # 修复建议 Agent
│
└── 编排层 (DiagnosisOrchestrator)
    ├── 并行 Agent 调度 (ThreadPoolExecutor)
    ├── 诊断流程编排
    ├── 影响范围分析
    └── 报告导出 (JSON)
```

---

## 🧠 核心设计亮点

### 1. 多 Agent 协作架构

```python
# 4 个 Agent 并行分析，互不干扰
with ThreadPoolExecutor(max_workers=4) as executor:
    futures = {
        executor.submit(agent.analyze, alert, logs, metrics, topology, history): name
        for name, agent in self.agents.items()
    }
```

每个 Agent 专注于单一维度，通过**独立分析 → 投票聚合**降低误诊率。

### 2. 长链推理 (Long-chain Reasoning)

```
告警触发
    ↓
并行数据采集 (日志/指标/拓扑/历史)
    ↓
Agent 独立分析 (4 个维度并行)
    ↓
加权投票决策 (避免单点偏差)
    ↓
一致性验证 (检查 Agent 共识度)
    ↓
深度推理 (置信度不足时触发)
    ↓
根因确认 + 置信度评估
    ↓
修复建议生成 (分级: P0/P1/长期)
```

### 3. 投票决策机制

| Agent | 权重 | 分析维度 | 优势 |
|-------|------|----------|------|
| LogAnalysisAgent | 0.25 | 异常日志模式 | 直接反映应用层错误 |
| MetricsCorrelationAgent | **0.30** | 时序指标关联 | **最客观，权重最高** |
| KnowledgeGraphAgent | 0.25 | 历史案例匹配 | 利用经验知识 |
| TopologyAgent | 0.20 | 服务依赖拓扑 | 识别级联故障 |

**综合置信度计算:**
```
confidence = weighted_score × (0.7 + 0.3 × consistency)
```

### 4. 模拟真实云原生环境

系统内置完整的模拟数据：

- **12 个微服务**: gateway, user-service, order-service, payment-service 等
- **真实依赖拓扑**: 含上下游依赖、命名空间、副本数
- **5 类历史故障案例**: 含症状特征、根因模式、解决方案
- **异常日志模式**: OOM、连接池耗尽、Redis 超时、消息积压等真实错误
- **时序指标模拟**: 从正常 → 恶化 → 崩溃的完整趋势

---

## 📊 诊断报告示例

```json
{
  "alert_id": "ALERT-20260429-105832-4821",
  "root_cause": "memory_leak",
  "confidence": 0.847,
  "affected_services": ["user-service", "database-primary", "cache-layer"],
  "evidence_chain": [
    {
      "source_agent": "log",
      "evidence": {
        "total_logs_analyzed": 20,
        "error_logs_count": 10,
        "pattern_matches": {
          "memory_leak": {"OutOfMemoryError": 3, "heap space": 2}
        }
      }
    },
    {
      "source_agent": "metrics",
      "evidence": {
        "heap_usage_percent": {"latest": 96.5, "trend": "increasing"},
        "gc_frequency_1min": {"latest": 23.5, "trend": "increasing"}
      }
    }
  ],
  "agent_votes": {
    "log": ["memory_leak", 0.85],
    "metrics": ["memory_leak", 0.92],
    "knowledge": ["memory_leak", 0.78],
    "topology": ["memory_leak", 0.65]
  },
  "reasoning_chain": [
    "1. 告警触发: [CRITICAL] user-service - heap_usage_percent = 96.5",
    "2. 并行采集: 获取 20 条日志, 30 个指标点, 拓扑节点 12 个",
    "3. Agent 独立分析: 4/4 个 Agent 识别为 memory_leak",
    "4. 加权投票决策: memory_leak 获得最高加权得分",
    "5. 一致性验证: 4/4 个 Agent 达成共识",
    "6. 根因确认: memory_leak (综合置信度: 0.847)"
  ],
  "remediation_steps": [
    "【立即执行 (P0)】",
    "1. 执行服务滚动重启: kubectl rollout restart deployment/user-service",
    "2. 临时扩容内存限制: kubectl patch deployment user-service ...",
    "【短期修复 (P1)】",
    "1. 使用 MAT/VisualVM 分析堆转储文件...",
    "【长期优化】",
    "1. 实施内存使用监控告警: heap_usage > 80%"
  ],
  "estimated_fix_time": "10-30 分钟"
}
```

---

## 🎯 支持的故障类型

| 故障类型 | 典型场景 | 检测特征 |
|----------|----------|----------|
| **MEMORY_LEAK** | Java 堆内存溢出 | Heap 使用率 > 90%, GC 频率激增 |
| **DB_CONNECTION_POOL_EXHAUSTED** | 数据库连接池耗尽 | Pending 连接数飙升, 查询超时 |
| **CACHE_FAILURE** | Redis 集群分区 | 缓存命中率骤降, DB QPS 激增 |
| **MESSAGE_QUEUE_BACKLOG** | Kafka 消费滞后 | Consumer lag > 100k, 磁盘使用率上升 |
| **DEPENDENCY_TIMEOUT** | 下游服务超时 | 熔断器开启, 重试耗尽, 级联故障 |
| **CPU_THROTTLE** | CPU 限流 | 节流率 > 80%, 负载极高 |
| **NETWORK_PARTITION** | 网络分区 | 节点间连通性异常 |
| **CONFIG_ERROR** | 配置错误 | 启动失败, 配置校验错误 |
| **DISK_FULL** | 磁盘写满 | 磁盘使用率 > 95% |

---

## 🔧 扩展开发

### 添加新的 Agent

```python
class CustomAgent(BaseAgent):
    def __init__(self):
        super().__init__("CustomAgent")

    def analyze(self, alert, logs, metrics, topology, history):
        # 实现自定义分析逻辑
        # 返回: (FaultType, confidence, evidence_list)
        return FaultType.UNKNOWN, 0.5, [{"custom": "evidence"}]
```

### 添加新的故障类型

```python
class FaultType(Enum):
    # ... 现有类型
    CUSTOM_FAULT = "custom_fault"
```

### 集成真实数据源

替换 `MockDataGenerator` 为真实数据接口：

```python
class PrometheusDataSource:
    def fetch_metrics(self, alert):
        # 调用 Prometheus API
        pass

class ElasticsearchDataSource:
    def fetch_logs(self, alert):
        # 调用 ES API
        pass
```

---

## 🛡️ 设计原则

1. **单一职责**: 每个 Agent 只负责一个分析维度
2. **容错设计**: 单个 Agent 失败不影响整体诊断
3. **可解释性**: 完整推理链透明输出，支持审计
4. **可扩展性**: 新 Agent 可无缝接入投票机制
5. **零依赖**: 纯 Python 标准库，部署零成本

---

## 📈 未来演进

- [ ] **LLM 增强**: 集成大模型进行自然语言日志分析
- [ ] **动态权重**: 基于历史准确率自动调整 Agent 权重
- [ ] **在线学习**: 诊断结果反馈，持续优化知识库
- [ ] **可视化界面**: Web UI 展示拓扑图和诊断流程
- [ ] **多集群支持**: 跨 K8s 集群的统一诊断
- [ ] **自动化修复**: 与运维平台集成，自动执行修复命令

---

## 📄 License

MIT License - 自由使用、修改和分发。

---

## 🤝 贡献

欢迎提交 Issue 和 PR，共同完善云原生故障诊断能力！

**核心贡献方向：**
- 新增故障场景和检测模式
- 优化 Agent 分析算法
- 补充真实生产环境案例
- 完善修复建议模板
