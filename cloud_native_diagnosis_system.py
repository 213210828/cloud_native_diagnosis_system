# 保存完整项目到 /mnt/agents/output/cloud_native_diagnosis_system.py

#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
云原生多 Agent 智能故障诊断系统 (Cloud-Native Multi-Agent Diagnosis System)
================================================================================
核心架构:
    1. 日志分析 Agent (LogAnalysisAgent)      - 解析异常日志模式
    2. 指标关联 Agent (MetricsCorrelationAgent) - 分析时序指标异常
    3. 知识图谱 Agent (KnowledgeGraphAgent)    - 检索历史故障案例
    4. 拓扑分析 Agent (TopologyAgent)          - 构建服务依赖拓扑
    5. 根因推理 Agent (RootCauseAgent)         - 多 Agent 投票决策 + 长链推理
    6. 修复建议 Agent (RemediationAgent)       - 生成可执行修复方案

执行流程:
    告警触发 → 并行数据采集 → Agent 协作分析 → 投票决策 → 根因定位 → 修复建议
"""

import json
import time
import random
import re
from datetime import datetime, timedelta
from typing import Dict, List, Tuple, Optional, Any
from dataclasses import dataclass, field
from enum import Enum
from collections import defaultdict
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed


# ==============================================================================
# 数据模型定义
# ==============================================================================

class Severity(Enum):
    CRITICAL = "critical"      # P0 - 服务完全不可用
    HIGH = "high"              # P1 - 核心功能受损
    MEDIUM = "medium"          # P2 - 部分功能异常
    LOW = "low"                # P3 - 轻微性能下降

class FaultType(Enum):
    MEMORY_LEAK = "memory_leak"
    CPU_THROTTLE = "cpu_throttle"
    NETWORK_PARTITION = "network_partition"
    DB_CONNECTION_POOL_EXHAUSTED = "db_connection_pool_exhausted"
    CACHE_FAILURE = "cache_failure"
    MESSAGE_QUEUE_BACKLOG = "message_queue_backlog"
    CONFIG_ERROR = "config_error"
    DEPENDENCY_TIMEOUT = "dependency_timeout"
    DISK_FULL = "disk_full"
    UNKNOWN = "unknown"

@dataclass
class Alert:
    """告警事件"""
    id: str
    service: str
    metric: str
    threshold: float
    current_value: float
    severity: Severity
    timestamp: datetime
    description: str
    namespace: str = "production"
    
    def to_dict(self) -> Dict:
        return {
            "id": self.id,
            "service": self.service,
            "metric": self.metric,
            "threshold": self.threshold,
            "current_value": self.current_value,
            "severity": self.severity.value,
            "timestamp": self.timestamp.isoformat(),
            "description": self.description,
            "namespace": self.namespace
        }

@dataclass
class LogEntry:
    """日志条目"""
    timestamp: datetime
    service: str
    level: str
    message: str
    trace_id: Optional[str] = None
    span_id: Optional[str] = None
    
    def to_dict(self) -> Dict:
        return {
            "timestamp": self.timestamp.isoformat(),
            "service": self.service,
            "level": self.level,
            "message": self.message,
            "trace_id": self.trace_id,
            "span_id": self.span_id
        }

@dataclass
class MetricPoint:
    """时序指标点"""
    timestamp: datetime
    service: str
    metric_name: str
    value: float
    labels: Dict[str, str] = field(default_factory=dict)

@dataclass
class ServiceNode:
    """服务拓扑节点"""
    name: str
    namespace: str
    dependencies: List[str] = field(default_factory=list)
    upstream: List[str] = field(default_factory=list)
    metadata: Dict[str, Any] = field(default_factory=dict)

@dataclass
class DiagnosisResult:
    """诊断结果"""
    alert_id: str
    root_cause: FaultType
    confidence: float
    affected_services: List[str]
    evidence_chain: List[Dict]
    remediation_steps: List[str]
    estimated_fix_time: str
    agent_votes: Dict[str, Tuple[FaultType, float]]
    reasoning_chain: List[str]
    timestamp: datetime = field(default_factory=datetime.now)
    
    def to_dict(self) -> Dict:
        return {
            "alert_id": self.alert_id,
            "root_cause": self.root_cause.value,
            "confidence": round(self.confidence, 3),
            "affected_services": self.affected_services,
            "evidence_chain": self.evidence_chain,
            "remediation_steps": self.remediation_steps,
            "estimated_fix_time": self.estimated_fix_time,
            "agent_votes": {k: (v[0].value, round(v[1], 3)) for k, v in self.agent_votes.items()},
            "reasoning_chain": self.reasoning_chain,
            "timestamp": self.timestamp.isoformat()
        }

@dataclass
class HistoricalCase:
    """历史故障案例"""
    id: str
    fault_type: FaultType
    symptoms: List[str]
    root_cause_pattern: str
    solution: str
    services_involved: List[str]
    occurrence_count: int = 1


# ==============================================================================
# 模拟数据生成器 (用于演示)
# ==============================================================================

class MockDataGenerator:
    """生成模拟的云原生环境数据"""
    
    SERVICES = [
        "user-service", "order-service", "payment-service", 
        "inventory-service", "notification-service", "gateway",
        "recommendation-service", "search-service", "cache-layer",
        "message-queue", "config-server", "database-primary"
    ]
    
    ERROR_PATTERNS = {
        FaultType.MEMORY_LEAK: [
            "OutOfMemoryError: Java heap space",
            "Memory limit exceeded: container killed by OOMKiller",
            "GC overhead limit exceeded after 15 consecutive full GCs",
            "Heap usage consistently above 95% for 10 minutes"
        ],
        FaultType.CPU_THROTTLE: [
            "CPU throttling detected: 80% throttling rate",
            "Context switches exceeded threshold: 50000/sec",
            "Load average critical: 45.2 on 8-core system"
        ],
        FaultType.DB_CONNECTION_POOL_EXHAUSTED: [
            "HikariPool-1 - Thread starvation or clock leap detected",
            "Unable to obtain connection from pool within 30000ms",
            "Connection pool exhausted: active=50, idle=0, pending=120"
        ],
        FaultType.CACHE_FAILURE: [
            "Redis connection timeout after 2000ms",
            "Cache cluster node unreachable: cache-node-3",
            "Cache hit ratio dropped to 12% from 85%"
        ],
        FaultType.MESSAGE_QUEUE_BACKLOG: [
            "Kafka consumer lag exceeded 100000 messages",
            "Message processing delay: average 45 seconds",
            "Queue depth critical: 500000 unprocessed messages"
        ],
        FaultType.DEPENDENCY_TIMEOUT: [
            "Circuit breaker OPEN for dependency: payment-service",
            "Read timed out after 5000ms calling external API",
            "Retry exhaustion: 3/3 attempts failed"
        ]
    }
    
    def __init__(self):
        self.topology = self._build_topology()
        self.historical_cases = self._build_knowledge_base()
        
    def _build_topology(self) -> Dict[str, ServiceNode]:
        """构建服务依赖拓扑"""
        topology = {
            "gateway": ServiceNode("gateway", "production", 
                                 dependencies=["user-service", "order-service", "search-service"],
                                 metadata={"type": "ingress", "replicas": 3}),
            "user-service": ServiceNode("user-service", "production",
                                      dependencies=["database-primary", "cache-layer"],
                                      upstream=["gateway"],
                                      metadata={"type": "microservice", "language": "java"}),
            "order-service": ServiceNode("order-service", "production",
                                       dependencies=["database-primary", "message-queue", "payment-service"],
                                       upstream=["gateway"],
                                       metadata={"type": "microservice", "language": "java"}),
            "payment-service": ServiceNode("payment-service", "production",
                                         dependencies=["database-primary", "cache-layer"],
                                         upstream=["order-service"],
                                         metadata={"type": "microservice", "language": "go"}),
            "inventory-service": ServiceNode("inventory-service", "production",
                                           dependencies=["database-primary", "cache-layer"],
                                           upstream=["order-service"],
                                           metadata={"type": "microservice", "language": "python"}),
            "search-service": ServiceNode("search-service", "production",
                                        dependencies=["cache-layer", "recommendation-service"],
                                        upstream=["gateway"],
                                        metadata={"type": "microservice", "language": "java"}),
            "recommendation-service": ServiceNode("recommendation-service", "production",
                                                dependencies=["cache-layer"],
                                                upstream=["search-service"],
                                                metadata={"type": "microservice", "language": "python"}),
            "notification-service": ServiceNode("notification-service", "production",
                                              dependencies=["message-queue"],
                                              upstream=["order-service"],
                                              metadata={"type": "microservice", "language": "nodejs"}),
            "database-primary": ServiceNode("database-primary", "production",
                                          upstream=["user-service", "order-service", "payment-service", "inventory-service"],
                                          metadata={"type": "database", "engine": "postgresql"}),
            "cache-layer": ServiceNode("cache-layer", "production",
                                     upstream=["user-service", "payment-service", "search-service", "inventory-service"],
                                     metadata={"type": "cache", "engine": "redis-cluster"}),
            "message-queue": ServiceNode("message-queue", "production",
                                       upstream=["order-service", "notification-service"],
                                       metadata={"type": "queue", "engine": "kafka"}),
            "config-server": ServiceNode("config-server", "production",
                                       upstream=self.SERVICES[:-1],
                                       metadata={"type": "infrastructure", "critical": True})
        }
        return topology
    
    def _build_knowledge_base(self) -> List[HistoricalCase]:
        """构建历史故障知识库"""
        return [
            HistoricalCase(
                id="CASE-2024-001",
                fault_type=FaultType.MEMORY_LEAK,
                symptoms=["heap_usage_high", "gc_frequency_increase", "response_time_degradation"],
                root_cause_pattern="java_heap_oom",
                solution="Restart service with increased heap size, then profile memory usage",
                services_involved=["user-service", "order-service"],
                occurrence_count=5
            ),
            HistoricalCase(
                id="CASE-2024-002",
                fault_type=FaultType.DB_CONNECTION_POOL_EXHAUSTED,
                symptoms=["connection_timeout", "thread_pool_exhaustion", "latency_spike"],
                root_cause_pattern="connection_pool_starvation",
                solution="Scale connection pool size, check for connection leaks, add circuit breaker",
                services_involved=["order-service", "payment-service"],
                occurrence_count=8
            ),
            HistoricalCase(
                id="CASE-2024-003",
                fault_type=FaultType.CACHE_FAILURE,
                symptoms=["cache_hit_ratio_drop", "db_load_increase", "latency_increase"],
                root_cause_pattern="redis_cluster_partition",
                solution="Failover to backup cache, investigate network partition, restart failed nodes",
                services_involved=["cache-layer", "search-service", "recommendation-service"],
                occurrence_count=3
            ),
            HistoricalCase(
                id="CASE-2024-004",
                fault_type=FaultType.MESSAGE_QUEUE_BACKLOG,
                symptoms=["consumer_lag_increase", "disk_usage_increase", "processing_delay"],
                root_cause_pattern="consumer_group_rebalance",
                solution="Scale consumer instances, investigate rebalancing issues, check partition distribution",
                services_involved=["message-queue", "notification-service"],
                occurrence_count=4
            ),
            HistoricalCase(
                id="CASE-2024-005",
                fault_type=FaultType.DEPENDENCY_TIMEOUT,
                symptoms=["circuit_breaker_open", "retry_exhaustion", "cascade_failure"],
                root_cause_pattern="downstream_service_degradation",
                solution="Enable fallback logic, scale downstream service, check network health",
                services_involved=["gateway", "order-service", "payment-service"],
                occurrence_count=6
            )
        ]
    
    def generate_alert(self, fault_type: Optional[FaultType] = None) -> Alert:
        """生成模拟告警"""
        if fault_type is None:
            fault_type = random.choice([
                FaultType.MEMORY_LEAK, FaultType.DB_CONNECTION_POOL_EXHAUSTED,
                FaultType.CACHE_FAILURE, FaultType.MESSAGE_QUEUE_BACKLOG,
                FaultType.DEPENDENCY_TIMEOUT
            ])
        
        service_map = {
            FaultType.MEMORY_LEAK: "user-service",
            FaultType.DB_CONNECTION_POOL_EXHAUSTED: "order-service",
            FaultType.CACHE_FAILURE: "cache-layer",
            FaultType.MESSAGE_QUEUE_BACKLOG: "message-queue",
            FaultType.DEPENDENCY_TIMEOUT: "gateway"
        }
        
        service = service_map.get(fault_type, random.choice(self.SERVICES))
        
        alert_configs = {
            FaultType.MEMORY_LEAK: {
                "metric": "heap_usage_percent",
                "threshold": 85.0,
                "current_value": 96.5,
                "severity": Severity.CRITICAL,
                "description": f"Heap memory usage critical on {service}"
            },
            FaultType.DB_CONNECTION_POOL_EXHAUSTED: {
                "metric": "connection_pool_pending",
                "threshold": 20.0,
                "current_value": 120.0,
                "severity": Severity.HIGH,
                "description": f"Database connection pool exhausted on {service}"
            },
            FaultType.CACHE_FAILURE: {
                "metric": "cache_hit_ratio",
                "threshold": 50.0,
                "current_value": 12.5,
                "severity": Severity.HIGH,
                "description": f"Cache hit ratio dropped critically on {service}"
            },
            FaultType.MESSAGE_QUEUE_BACKLOG: {
                "metric": "consumer_lag",
                "threshold": 10000.0,
                "current_value": 150000.0,
                "severity": Severity.CRITICAL,
                "description": f"Message consumer lag critical on {service}"
            },
            FaultType.DEPENDENCY_TIMEOUT: {
                "metric": "dependency_timeout_rate",
                "threshold": 5.0,
                "current_value": 45.8,
                "severity": Severity.HIGH,
                "description": f"Dependency timeout rate critical on {service}"
            }
        }
        
        config = alert_configs.get(fault_type, {
            "metric": "custom_metric",
            "threshold": 100.0,
            "current_value": 150.0,
            "severity": Severity.MEDIUM,
            "description": f"Unknown anomaly detected on {service}"
        })
        
        return Alert(
            id=f"ALERT-{datetime.now().strftime('%Y%m%d-%H%M%S')}-{random.randint(1000, 9999)}",
            service=service,
            metric=config["metric"],
            threshold=config["threshold"],
            current_value=config["current_value"],
            severity=config["severity"],
            timestamp=datetime.now(),
            description=config["description"]
        )
    
    def generate_logs(self, alert: Alert, fault_type: FaultType, count: int = 20) -> List[LogEntry]:
        """生成与故障相关的日志"""
        logs = []
        base_time = alert.timestamp - timedelta(minutes=10)
        
        # 生成正常日志
        for i in range(count // 2):
            logs.append(LogEntry(
                timestamp=base_time + timedelta(seconds=i*30),
                service=alert.service,
                level="INFO",
                message=f"Normal request processing: GET /api/v1/health, latency=45ms",
                trace_id=f"trace-{random.randint(10000, 99999)}"
            ))
        
        # 生成异常日志
        error_messages = self.ERROR_PATTERNS.get(fault_type, ["Unknown error occurred"])
        for i in range(count // 2, count):
            logs.append(LogEntry(
                timestamp=base_time + timedelta(minutes=5, seconds=i*10),
                service=alert.service if random.random() > 0.3 else random.choice(self.SERVICES),
                level="ERROR" if random.random() > 0.2 else "WARN",
                message=random.choice(error_messages),
                trace_id=f"trace-{random.randint(10000, 99999)}"
            ))
        
        # 添加级联故障日志
        if fault_type in [FaultType.DB_CONNECTION_POOL_EXHAUSTED, FaultType.CACHE_FAILURE]:
            affected = self.topology[alert.service].upstream[:2] if alert.service in self.topology else []
            for svc in affected:
                logs.append(LogEntry(
                    timestamp=base_time + timedelta(minutes=7),
                    service=svc,
                    level="ERROR",
                    message=f"Cascade failure: dependency {alert.service} unreachable, circuit breaker OPEN",
                    trace_id=f"trace-cascade-{random.randint(10000, 99999)}"
                ))
        
        return sorted(logs, key=lambda x: x.timestamp)
    
    def generate_metrics(self, alert: Alert, fault_type: FaultType, points: int = 30) -> List[MetricPoint]:
        """生成时序指标数据"""
        metrics = []
        base_time = alert.timestamp - timedelta(minutes=15)
        
        metric_configs = {
            FaultType.MEMORY_LEAK: [
                ("heap_usage_percent", 60, 5, 85, 98),
                ("gc_frequency_1min", 2, 1, 10, 25),
                ("response_time_p99", 100, 20, 500, 2000)
            ],
            FaultType.DB_CONNECTION_POOL_EXHAUSTED: [
                ("connection_pool_active", 20, 5, 45, 50),
                ("connection_pool_pending", 0, 2, 15, 120),
                ("db_query_latency_p99", 50, 10, 300, 5000)
            ],
            FaultType.CACHE_FAILURE: [
                ("cache_hit_ratio", 85, 5, 60, 12),
                ("cache_latency_ms", 2, 1, 10, 100),
                ("db_qps", 1000, 100, 3000, 8000)
            ],
            FaultType.MESSAGE_QUEUE_BACKLOG: [
                ("consumer_lag", 100, 50, 5000, 150000),
                ("message_processing_rate", 5000, 500, 3000, 500),
                ("disk_usage_percent", 45, 5, 70, 85)
            ],
            FaultType.DEPENDENCY_TIMEOUT: [
                ("dependency_timeout_rate", 0.5, 0.2, 5, 45),
                ("circuit_breaker_open_count", 0, 0, 1, 5),
                ("retry_attempts_avg", 1, 0, 2, 4)
            ]
        }
        
        configs = metric_configs.get(fault_type, [("custom_metric", 50, 10, 100, 150)])
        
        for i in range(points):
            timestamp = base_time + timedelta(seconds=i*30)
            progress = i / points  # 0 to 1
            
            for metric_name, base, noise, warning, critical in configs:
                # 模拟指标从正常到异常的变化
                if progress < 0.5:
                    value = base + random.gauss(0, noise)
                elif progress < 0.7:
                    value = base + (warning - base) * ((progress - 0.5) / 0.2) + random.gauss(0, noise)
                else:
                    value = warning + (critical - warning) * ((progress - 0.7) / 0.3) + random.gauss(0, noise)
                
                metrics.append(MetricPoint(
                    timestamp=timestamp,
                    service=alert.service,
                    metric_name=metric_name,
                    value=max(0, value),
                    labels={"namespace": "production", "pod": f"{alert.service}-pod-{random.randint(1,3)}"}
                ))
        
        return metrics


# ==============================================================================
# Agent 基类与具体实现
# ==============================================================================

class BaseAgent:
    """Agent 基类"""
    
    def __init__(self, name: str):
        self.name = name
        self.confidence = 0.0
        self.evidence = []
        
    def analyze(self, alert: Alert, logs: List[LogEntry], metrics: List[MetricPoint], 
                topology: Dict[str, ServiceNode], history: List[HistoricalCase]) -> Tuple[FaultType, float, List[Dict]]:
        """
        执行分析，返回 (故障类型, 置信度, 证据列表)
        """
        raise NotImplementedError
    
    def _log_reasoning(self, step: str):
        """记录推理步骤"""
        self.evidence.append({
            "agent": self.name,
            "step": step,
            "timestamp": datetime.now().isoformat()
        })


class LogAnalysisAgent(BaseAgent):
    """日志分析 Agent - 通过异常日志模式识别故障类型"""
    
    # 日志模式与故障类型的映射
    PATTERN_SIGNATURES = {
        FaultType.MEMORY_LEAK: [
            r"OutOfMemoryError",
            r"heap space",
            r"OOMKiller",
            r"GC overhead limit"
        ],
        FaultType.CPU_THROTTLE: [
            r"CPU throttling",
            r"context switches",
            r"load average"
        ],
        FaultType.DB_CONNECTION_POOL_EXHAUSTED: [
            r"connection.*pool",
            r"HikariPool",
            r"Unable to obtain connection"
        ],
        FaultType.CACHE_FAILURE: [
            r"Redis.*timeout",
            r"cache.*unreachable",
            r"cache hit ratio"
        ],
        FaultType.MESSAGE_QUEUE_BACKLOG: [
            r"consumer lag",
            r"backlog",
            r"unprocessed messages"
        ],
        FaultType.DEPENDENCY_TIMEOUT: [
            r"circuit breaker",
            r"Read timed out",
            r"Retry exhaustion"
        ]
    }
    
    def __init__(self):
        super().__init__("LogAnalysisAgent")
        
    def analyze(self, alert, logs, metrics, topology, history) -> Tuple[FaultType, float, List[Dict]]:
        self._log_reasoning(f"开始分析 {len(logs)} 条日志，告警服务: {alert.service}")
        
        # 统计各服务的错误日志数量
        error_counts = defaultdict(int)
        pattern_matches = defaultdict(lambda: defaultdict(int))
        
        for log in logs:
            if log.level in ["ERROR", "WARN"]:
                error_counts[log.service] += 1
                
                # 匹配故障模式
                for fault_type, patterns in self.PATTERN_SIGNATURES.items():
                    for pattern in patterns:
                        if re.search(pattern, log.message, re.IGNORECASE):
                            pattern_matches[fault_type][pattern] += 1
        
        self._log_reasoning(f"错误日志分布: {dict(error_counts)}")
        self._log_reasoning(f"模式匹配结果: { {k: dict(v) for k, v in pattern_matches.items()} }")
        
        # 找出最匹配的故障类型
        best_match = FaultType.UNKNOWN
        best_score = 0
        
        for fault_type, patterns in pattern_matches.items():
            score = sum(patterns.values())
            if score > best_score:
                best_score = score
                best_match = fault_type
        
        # 计算置信度：基于匹配数量和日志总量
        total_errors = sum(error_counts.values())
        if total_errors > 0:
            confidence = min(0.95, 0.3 + (best_score / total_errors) * 0.6 + (total_errors / len(logs)) * 0.1)
        else:
            confidence = 0.1
            
        self._log_reasoning(f"最佳匹配: {best_match.value}, 置信度: {confidence:.3f}")
        
        evidence = {
            "total_logs_analyzed": len(logs),
            "error_logs_count": total_errors,
            "pattern_matches": {k.value: dict(v) for k, v in pattern_matches.items()},
            "top_error_services": sorted(error_counts.items(), key=lambda x: x[1], reverse=True)[:3]
        }
        
        return best_match, confidence, [evidence] + self.evidence


class MetricsCorrelationAgent(BaseAgent):
    """指标关联 Agent - 通过时序指标异常模式识别故障"""
    
    # 指标特征与故障类型的映射
    METRIC_PROFILES = {
        FaultType.MEMORY_LEAK: {
            "required": ["heap_usage_percent", "gc_frequency_1min"],
            "indicators": {
                "heap_usage_percent": lambda v: v > 90,
                "gc_frequency_1min": lambda v: v > 10,
                "response_time_p99": lambda v: v > 1000
            }
        },
        FaultType.DB_CONNECTION_POOL_EXHAUSTED: {
            "required": ["connection_pool_pending", "connection_pool_active"],
            "indicators": {
                "connection_pool_pending": lambda v: v > 50,
                "connection_pool_active": lambda v: v > 45,
                "db_query_latency_p99": lambda v: v > 1000
            }
        },
        FaultType.CACHE_FAILURE: {
            "required": ["cache_hit_ratio"],
            "indicators": {
                "cache_hit_ratio": lambda v: v < 30,
                "cache_latency_ms": lambda v: v > 50,
                "db_qps": lambda v: v > 5000
            }
        },
        FaultType.MESSAGE_QUEUE_BACKLOG: {
            "required": ["consumer_lag"],
            "indicators": {
                "consumer_lag": lambda v: v > 50000,
                "message_processing_rate": lambda v: v < 1000,
                "disk_usage_percent": lambda v: v > 80
            }
        },
        FaultType.DEPENDENCY_TIMEOUT: {
            "required": ["dependency_timeout_rate"],
            "indicators": {
                "dependency_timeout_rate": lambda v: v > 20,
                "circuit_breaker_open_count": lambda v: v > 0,
                "retry_attempts_avg": lambda v: v > 2
            }
        }
    }
    
    def __init__(self):
        super().__init__("MetricsCorrelationAgent")
        
    def analyze(self, alert, logs, metrics, topology, history) -> Tuple[FaultType, float, List[Dict]]:
        self._log_reasoning(f"开始分析 {len(metrics)} 个指标点，告警指标: {alert.metric}")
        
        # 按指标名称分组
        metric_groups = defaultdict(list)
        for m in metrics:
            metric_groups[m.metric_name].append(m.value)
        
        # 计算每个指标的最新值和趋势
        metric_stats = {}
        for name, values in metric_groups.items():
            if values:
                metric_stats[name] = {
                    "latest": values[-1],
                    "mean": sum(values) / len(values),
                    "max": max(values),
                    "trend": "increasing" if len(values) > 1 and values[-1] > values[0] else "stable",
                    "anomaly_score": abs(values[-1] - sum(values)/len(values)) / (sum(values)/len(values) + 0.001)
                }
        
        self._log_reasoning(f"指标统计: { {k: {kk: round(vv, 2) if isinstance(vv, float) else vv for kk, vv in v.items()} for k, v in metric_stats.items()} }")
        
        # 匹配故障类型
        best_match = FaultType.UNKNOWN
        best_score = 0
        
        for fault_type, profile in self.METRIC_PROFILES.items():
            score = 0
            matched_indicators = []
            
            # 检查必需指标是否存在
            required_present = all(r in metric_stats for r in profile["required"])
            if not required_present:
                continue
                
            # 检查指标指示器
            for metric_name, condition in profile["indicators"].items():
                if metric_name in metric_stats:
                    if condition(metric_stats[metric_name]["latest"]):
                        score += 1
                        matched_indicators.append(metric_name)
            
            # 趋势加分
            for req in profile["required"]:
                if req in metric_stats and metric_stats[req]["trend"] == "increasing":
                    score += 0.5
            
            if score > best_score:
                best_score = score
                best_match = fault_type
        
        # 计算置信度
        max_possible_score = max(len(p["indicators"]) + len(p["required"])*0.5 for p in self.METRIC_PROFILES.values())
        confidence = min(0.95, 0.2 + (best_score / max_possible_score) * 0.7) if best_score > 0 else 0.15
        
        self._log_reasoning(f"最佳匹配: {best_match.value}, 指标得分: {best_score}, 置信度: {confidence:.3f}")
        
        evidence = {
            "metrics_analyzed": len(metric_groups),
            "metric_statistics": metric_stats,
            "matched_indicators": matched_indicators if best_match != FaultType.UNKNOWN else [],
            "alert_metric_value": alert.current_value
        }
        
        return best_match, confidence, [evidence] + self.evidence


class KnowledgeGraphAgent(BaseAgent):
    """知识图谱 Agent - 基于历史故障案例进行模式匹配"""
    
    def __init__(self):
        super().__init__("KnowledgeGraphAgent")
        
    def analyze(self, alert, logs, metrics, topology, history) -> Tuple[FaultType, float, List[Dict]]:
        self._log_reasoning(f"查询知识库，当前案例数: {len(history)}")
        
        # 提取当前告警的症状特征
        current_symptoms = self._extract_symptoms(alert, logs, metrics)
        self._log_reasoning(f"提取症状特征: {current_symptoms}")
        
        # 计算与历史案例的相似度
        case_scores = []
        for case in history:
            similarity = self._calculate_similarity(current_symptoms, case)
            case_scores.append((case, similarity))
        
        # 排序并选择最相似的案例
        case_scores.sort(key=lambda x: x[1], reverse=True)
        best_case, best_similarity = case_scores[0] if case_scores else (None, 0)
        
        if best_case and best_similarity > 0.3:
            best_match = best_case.fault_type
            confidence = min(0.9, 0.3 + best_similarity * 0.6)
            matched_case = best_case.id
            solution_hint = best_case.solution
            self._log_reasoning(f"匹配历史案例: {best_case.id}, 相似度: {best_similarity:.3f}")
        else:
            best_match = FaultType.UNKNOWN
            confidence = 0.2
            matched_case = None
            solution_hint = "No similar historical case found"
            self._log_reasoning("未找到匹配的历史案例")
        
        evidence = {
            "current_symptoms": current_symptoms,
            "matched_case": matched_case,
            "case_similarity": round(best_similarity, 3) if best_case else 0,
            "historical_solution_hint": solution_hint,
            "top_similar_cases": [
                {"id": c.id, "type": c.fault_type.value, "similarity": round(s, 3)}
                for c, s in case_scores[:3]
            ]
        }
        
        return best_match, confidence, [evidence] + self.evidence
    
    def _extract_symptoms(self, alert: Alert, logs: List[LogEntry], metrics: List[MetricPoint]) -> List[str]:
        """从当前数据中提取症状特征"""
        symptoms = []
        
        # 从告警提取
        if "memory" in alert.metric or "heap" in alert.metric:
            symptoms.append("heap_usage_high")
        if "connection" in alert.metric:
            symptoms.append("connection_timeout")
        if "cache" in alert.metric:
            symptoms.append("cache_hit_ratio_drop")
        if "consumer" in alert.metric or "lag" in alert.metric:
            symptoms.append("consumer_lag_increase")
        if "timeout" in alert.metric:
            symptoms.append("dependency_timeout")
        
        # 从日志提取
        for log in logs:
            if "OOM" in log.message or "OutOfMemory" in log.message:
                symptoms.append("oom_error")
            if "circuit breaker" in log.message.lower():
                symptoms.append("circuit_breaker_open")
            if "timeout" in log.message.lower():
                symptoms.append("timeout_error")
        
        # 从指标提取
        metric_groups = defaultdict(list)
        for m in metrics:
            metric_groups[m.metric_name].append(m.value)
        
        if "heap_usage_percent" in metric_groups and max(metric_groups["heap_usage_percent"]) > 90:
            symptoms.append("gc_frequency_increase")
        if "connection_pool_pending" in metric_groups and max(metric_groups["connection_pool_pending"]) > 50:
            symptoms.append("thread_pool_exhaustion")
        
        return list(set(symptoms))
    
    def _calculate_similarity(self, symptoms: List[str], case: HistoricalCase) -> float:
        """计算症状与历史案例的相似度"""
        if not symptoms or not case.symptoms:
            return 0.0
        
        # Jaccard 相似度
        set1 = set(symptoms)
        set2 = set(case.symptoms)
        intersection = len(set1 & set2)
        union = len(set1 | set2)
        
        jaccard = intersection / union if union > 0 else 0
        
        # 服务重叠度
        service_overlap = 0
        # 这里简化处理，实际应该传入当前涉及的服务列表
        
        # 综合相似度
        return jaccard * 0.8 + service_overlap * 0.2


class TopologyAgent(BaseAgent):
    """拓扑分析 Agent - 分析服务依赖关系和级联影响"""
    
    def __init__(self):
        super().__init__("TopologyAgent")
        
    def analyze(self, alert, logs, metrics, topology, history) -> Tuple[FaultType, float, List[Dict]]:
        self._log_reasoning(f"分析服务拓扑，告警服务: {alert.service}")
        
        if alert.service not in topology:
            self._log_reasoning("告警服务不在拓扑图中")
            return FaultType.UNKNOWN, 0.1, [{"error": "Service not in topology"}]
        
        node = topology[alert.service]
        
        # 分析依赖路径
        dependencies = node.dependencies
        upstream_services = node.upstream
        
        self._log_reasoning(f"服务 {alert.service} 依赖: {dependencies}, 上游服务: {upstream_services}")
        
        # 检查级联故障迹象
        cascade_indicators = self._detect_cascade(logs, alert.service, upstream_services)
        
        # 基于拓扑位置推断故障类型
        inferred_type = self._infer_fault_type(alert, dependencies, cascade_indicators)
        
        # 置信度基于拓扑复杂度
        confidence = 0.4 + min(0.3, len(dependencies) * 0.05) + (0.2 if cascade_indicators["has_cascade"] else 0)
        confidence = min(0.85, confidence)
        
        self._log_reasoning(f"级联故障检测: {cascade_indicators['has_cascade']}, 推断类型: {inferred_type.value}")
        
        evidence = {
            "service_topology": {
                "service": alert.service,
                "dependencies": dependencies,
                "upstream": upstream_services,
                "depth": self._calculate_depth(alert.service, topology)
            },
            "cascade_analysis": cascade_indicators,
            "affected_services_count": len(cascade_indicators["affected_services"]),
            "critical_path_services": self._find_critical_path(alert.service, topology)
        }
        
        return inferred_type, confidence, [evidence] + self.evidence
    
    def _detect_cascade(self, logs: List[LogEntry], source_service: str, 
                       upstream: List[str]) -> Dict:
        """检测级联故障"""
        affected = set()
        cascade_logs = []
        
        for log in logs:
            if log.service in upstream and "cascade" in log.message.lower():
                affected.add(log.service)
                cascade_logs.append(log.to_dict())
            if log.service in upstream and any(x in log.message.lower() for x in ["circuit breaker", "unreachable", "timeout"]):
                affected.add(log.service)
        
        return {
            "has_cascade": len(affected) > 0,
            "affected_services": list(affected),
            "cascade_logs_count": len(cascade_logs),
            "source_service": source_service
        }
    
    def _infer_fault_type(self, alert: Alert, dependencies: List[str], 
                         cascade: Dict) -> FaultType:
        """基于拓扑推断故障类型"""
        # 如果依赖包含数据库，可能是连接池问题
        if any("db" in dep or "database" in dep for dep in dependencies):
            if "connection" in alert.metric or "pool" in alert.metric:
                return FaultType.DB_CONNECTION_POOL_EXHAUSTED
        
        # 如果依赖包含缓存，可能是缓存问题
        if any("cache" in dep for dep in dependencies):
            if "cache" in alert.metric:
                return FaultType.CACHE_FAILURE
        
        # 如果依赖包含消息队列
        if any("queue" in dep or "kafka" in dep for dep in dependencies):
            if "consumer" in alert.metric or "lag" in alert.metric:
                return FaultType.MESSAGE_QUEUE_BACKLOG
        
        # 如果有级联故障，可能是依赖超时
        if cascade["has_cascade"]:
            return FaultType.DEPENDENCY_TIMEOUT
        
        # 默认根据告警指标判断
        if "memory" in alert.metric or "heap" in alert.metric:
            return FaultType.MEMORY_LEAK
        
        return FaultType.UNKNOWN
    
    def _calculate_depth(self, service: str, topology: Dict[str, ServiceNode], 
                        visited: set = None) -> int:
        """计算服务在拓扑中的深度"""
        if visited is None:
            visited = set()
        
        if service in visited or service not in topology:
            return 0
        
        visited.add(service)
        node = topology[service]
        
        if not node.dependencies:
            return 1
        
        return 1 + max(self._calculate_depth(dep, topology, visited.copy()) 
                      for dep in node.dependencies)
    
    def _find_critical_path(self, service: str, topology: Dict[str, ServiceNode]) -> List[str]:
        """找到从该服务出发的关键路径"""
        critical = [service]
        if service in topology:
            critical.extend(topology[service].dependencies[:2])  # 简化：取前两个依赖
        return critical


# ==============================================================================
# 根因推理引擎 - 多 Agent 投票决策 + 长链推理
# ==============================================================================

class RootCauseAgent(BaseAgent):
    """
    根因推理 Agent - 核心决策引擎
    实现多 Agent 投票机制 + 长链推理
    """
    
    # Agent 权重配置（可根据历史准确率动态调整）
    AGENT_WEIGHTS = {
        "LogAnalysisAgent": 0.25,
        "MetricsCorrelationAgent": 0.30,
        "KnowledgeGraphAgent": 0.25,
        "TopologyAgent": 0.20
    }
    
    # 置信度阈值
    CONFIDENCE_THRESHOLD = 0.6
    
    def __init__(self):
        super().__init__("RootCauseAgent")
        self.reasoning_chain = []
        
    def analyze(self, alert, logs, metrics, topology, history) -> Tuple[FaultType, float, List[Dict]]:
        raise NotImplementedError("RootCauseAgent 使用 vote_and_reason 方法")
    
    def vote_and_reason(self, alert: Alert, agent_results: Dict[str, Tuple[FaultType, float, List[Dict]]],
                       logs: List[LogEntry], metrics: List[MetricPoint], 
                       topology: Dict[str, ServiceNode]) -> Tuple[FaultType, float, List[str], Dict]:
        """
        多 Agent 投票决策 + 长链推理
        
        返回: (根因类型, 综合置信度, 推理链, 投票详情)
        """
        self._log_reasoning("=== 启动多 Agent 投票决策机制 ===")
        self._log_reasoning(f"参与投票 Agent 数: {len(agent_results)}")
        
        # 步骤 1: 收集各 Agent 投票
        votes = {}
        for agent_name, (fault_type, confidence, evidence) in agent_results.items():
            votes[agent_name] = (fault_type, confidence)
            self._log_reasoning(f"[投票] {agent_name} -> {fault_type.value} (置信度: {confidence:.3f})")
        
        # 步骤 2: 加权投票计算
        weighted_scores = defaultdict(float)
        confidence_map = defaultdict(list)
        
        for agent_name, (fault_type, confidence) in votes.items():
            weight = self.AGENT_WEIGHTS.get(agent_name, 0.2)
            weighted_scores[fault_type] += confidence * weight
            confidence_map[fault_type].append((agent_name, confidence, weight))
        
        self._log_reasoning(f"加权得分: { {k.value: round(v, 3) for k, v in weighted_scores.items()} }")
        
        # 步骤 3: 选择得票最高的故障类型
        if weighted_scores:
            best_fault = max(weighted_scores.items(), key=lambda x: x[1])
            root_cause = best_fault[0]
            raw_score = best_fault[1]
        else:
            root_cause = FaultType.UNKNOWN
            raw_score = 0
        
        # 步骤 4: 计算综合置信度（考虑 Agent 一致性）
        supporting_agents = [a for a, (f, c) in votes.items() if f == root_cause]
        consistency = len(supporting_agents) / len(votes) if votes else 0
        
        # 综合置信度 = 加权得分 * 一致性系数
        final_confidence = raw_score * (0.7 + 0.3 * consistency)
        final_confidence = min(0.98, final_confidence)
        
        self._log_reasoning(f"初步判定根因: {root_cause.value}")
        self._log_reasoning(f"支持 Agent 数: {len(supporting_agents)}/{len(votes)}, 一致性: {consistency:.2f}")
        self._log_reasoning(f"综合置信度: {final_confidence:.3f}")
        
        # 步骤 5: 长链推理 - 构建完整证据链
        reasoning_chain = self._build_reasoning_chain(
            alert, root_cause, votes, logs, metrics, topology, confidence_map
        )
        
        # 步骤 6: 如果置信度不足，触发深度推理
        if final_confidence < self.CONFIDENCE_THRESHOLD:
            self._log_reasoning("置信度低于阈值，启动深度推理...")
            root_cause, final_confidence = self._deep_reasoning(
                alert, root_cause, final_confidence, votes, logs, metrics, topology
            )
        
        vote_details = {
            "weighted_scores": {k.value: round(v, 3) for k, v in weighted_scores.items()},
            "consistency": round(consistency, 3),
            "supporting_agents": supporting_agents,
            "dissenting_agents": [a for a, (f, c) in votes.items() if f != root_cause]
        }
        
        return root_cause, final_confidence, reasoning_chain, vote_details
    
    def _build_reasoning_chain(self, alert, root_cause, votes, logs, metrics, topology, confidence_map) -> List[str]:
        """构建长链推理过程"""
        chain = []
        
        # 链 1: 告警触发
        chain.append(f"1. 告警触发: [{alert.severity.value.upper()}] {alert.service} - {alert.metric} = {alert.current_value} (阈值: {alert.threshold})")
        
        # 链 2: 数据采集
        chain.append(f"2. 并行采集: 获取 {len(logs)} 条日志, {len(metrics)} 个指标点, 拓扑节点 {len(topology)} 个")
        
        # 链 3: Agent 独立分析
        chain.append(f"3. Agent 独立分析:")
        for agent, (fault, conf) in votes.items():
            chain.append(f"   - {agent}: 识别为 {fault.value} (置信度 {conf:.2f})")
        
        # 链 4: 加权投票
        chain.append(f"4. 加权投票决策: 各 Agent 按权重 {self.AGENT_WEIGHTS} 投票")
        for fault, agents_info in confidence_map.items():
            if fault == root_cause:
                chain.append(f"   -> {fault.value} 获得最高加权得分 (支持 Agent: {[a[0] for a in agents_info]})")
        
        # 链 5: 一致性检查
        supporting = [a for a, (f, c) in votes.items() if f == root_cause]
        chain.append(f"5. 一致性验证: {len(supporting)}/{len(votes)} 个 Agent 达成共识")
        
        # 链 6: 根因确认
        chain.append(f"6. 根因确认: {root_cause.value} (综合置信度: {min(0.98, sum(c for _, c in votes.items() if _ == root_cause) / len(supporting) if supporting else 0):.3f})")
        
        return chain
    
    def _deep_reasoning(self, alert, current_root, current_conf, votes, logs, metrics, topology) -> Tuple[FaultType, float]:
        """深度推理 - 当置信度不足时进行交叉验证"""
        # 策略 1: 检查时间相关性
        time_correlation = self._check_temporal_correlation(logs, metrics)
        
        # 策略 2: 检查空间相关性（拓扑邻近性）
        spatial_correlation = self._check_spatial_correlation(alert, topology, logs)
        
        # 策略 3: 如果多个 Agent 意见分歧严重，选择有历史案例支持的
        if len(set(f.value for f, _ in votes.values())) > 2:
            # 倾向于选择有明确指标异常的
            metric_agent_vote = votes.get("MetricsCorrelationAgent", (FaultType.UNKNOWN, 0))
            if metric_agent_vote[1] > 0.5:
                current_root = metric_agent_vote[0]
                current_conf = min(0.75, current_conf + 0.15)
                self._log_reasoning(f"深度推理: 指标异常明确，采纳 MetricsCorrelationAgent 意见 -> {current_root.value}")
        
        # 策略 4: 级联故障优先
        if spatial_correlation.get("cascade_detected", False):
            if current_root != FaultType.DEPENDENCY_TIMEOUT:
                self._log_reasoning("深度推理: 检测到级联故障特征，重新评估...")
                # 如果原始根因不是依赖超时，但检测到级联，保持原判但提升置信度
                current_conf = min(0.8, current_conf + 0.1)
        
        return current_root, current_conf
    
    def _check_temporal_correlation(self, logs: List[LogEntry], metrics: List[MetricPoint]) -> Dict:
        """检查时间维度上的相关性"""
        # 简化实现：检查日志和指标异常是否同时出现
        error_times = [log.timestamp for log in logs if log.level == "ERROR"]
        if not error_times or not metrics:
            return {"correlation": 0}
        
        metric_times = [m.timestamp for m in metrics if m.value > sum(mm.value for mm in metrics)/len(metrics) * 1.5]
        
        # 计算时间重叠度
        overlap = 0
        for et in error_times:
            for mt in metric_times:
                if abs((et - mt).total_seconds()) < 60:
                    overlap += 1
        
        return {
            "correlation": overlap / max(len(error_times), 1),
            "error_spike_times": len(error_times),
            "metric_spike_times": len(metric_times)
        }
    
    def _check_spatial_correlation(self, alert: Alert, topology: Dict[str, ServiceNode], 
                                   logs: List[LogEntry]) -> Dict:
        """检查空间维度上的相关性"""
        if alert.service not in topology:
            return {"cascade_detected": False}
        
        node = topology[alert.service]
        affected_upstream = set()
        
        for log in logs:
            if log.service in node.upstream and log.level == "ERROR":
                affected_upstream.add(log.service)
        
        return {
            "cascade_detected": len(affected_upstream) > 0,
            "affected_upstream": list(affected_upstream),
            "dependency_count": len(node.dependencies)
        }


class RemediationAgent(BaseAgent):
    """修复建议 Agent - 根据根因生成可执行的修复方案"""
    
    REMEDIATION_TEMPLATES = {
        FaultType.MEMORY_LEAK: {
            "immediate": [
                "1. 执行服务滚动重启: `kubectl rollout restart deployment/{service} -n {namespace}`",
                "2. 临时扩容内存限制: `kubectl patch deployment {service} -p '{{\\\"spec\\\":{{\\\"template\\\":{{\\\"spec\\\":{{\\\"containers\\\":[{{\\\"name\\\":\\\"{service}\\\",\\\"resources\\\":{{\\\"limits\\\":{{\\\"memory\\\":\\\"4Gi\\\"}}}}}}]}}}}}}}'`",
                "3. 开启 GC 日志: `-Xlog:gc*:file=/var/log/gc.log:time,uptime,level,tags`"
            ],
            "short_term": [
                "1. 使用 MAT/VisualVM 分析堆转储文件，定位内存泄漏源",
                "2. 检查静态集合/缓存是否存在无界增长",
                "3. 代码审查: 检查未关闭的资源连接和监听器"
            ],
            "long_term": [
                "1. 实施内存使用监控告警: heap_usage > 80%",
                "2. 引入自动化压测检测内存泄漏",
                "3. 考虑使用 Off-Heap 缓存减少 GC 压力"
            ],
            "estimated_time": "10-30 分钟"
        },
        FaultType.DB_CONNECTION_POOL_EXHAUSTED: {
            "immediate": [
                "1. 扩容连接池: `kubectl patch configmap db-config --type merge -p '{{\\\"data\\\":{{\\\"max_pool_size\\\":\\\"100\\\"}}}}'`",
                "2. 重启受影响服务以释放僵尸连接",
                "3. 开启数据库连接监控: `show processlist;` 检查 Sleep 连接"
            ],
            "short_term": [
                "1. 检查代码中连接未关闭的情况（try-with-resources）",
                "2. 添加连接池健康检查: `connectionTestQuery=SELECT 1`",
                "3. 实施连接池熔断: Hystrix 或 Sentinel"
            ],
            "long_term": [
                "1. 数据库读写分离，分散连接压力",
                "2. 引入连接池动态伸缩（基于负载自动调整）",
                "3. 评估是否需要分库分表减少单库连接数"
            ],
            "estimated_time": "5-15 分钟"
        },
        FaultType.CACHE_FAILURE: {
            "immediate": [
                "1. 切换到备份缓存集群: `redis-cli CLUSTER FAILOVER`",
                "2. 临时降级: 关闭缓存依赖，直接查询数据库",
                "3. 重启故障缓存节点: `kubectl delete pod cache-node-X`"
            ],
            "short_term": [
                "1. 检查网络分区: `ping` 和 `redis-cli --cluster check`",
                "2. 修复缓存节点内存/CPU 问题",
                "3. 重新平衡集群槽位"
            ],
            "long_term": [
                "1. 实施缓存多活架构（跨可用区部署）",
                "2. 添加缓存降级策略（本地缓存 + 兜底逻辑）",
                "3. 缓存预热和自动故障转移机制"
            ],
            "estimated_time": "5-20 分钟"
        },
        FaultType.MESSAGE_QUEUE_BACKLOG: {
            "immediate": [
                "1. 紧急扩容消费者: `kubectl scale deployment consumer --replicas=10`",
                "2. 增加分区数: `kafka-topics.sh --alter --topic orders --partitions 12`",
                "3. 临时跳过非关键消息（配置死信队列）"
            ],
            "short_term": [
                "1. 优化消费者逻辑: 批量处理 + 异步提交",
                "2. 检查消费者再平衡问题（避免频繁 rebalance）",
                "3. 监控消费速率 vs 生产速率"
            ],
            "long_term": [
                "1. 实施自动扩缩容（基于 lag 指标）",
                "2. 消息分级处理（关键/非关键分流）",
                "3. 评估是否需要引入流处理（Kafka Streams/Flink）"
            ],
            "estimated_time": "10-20 分钟"
        },
        FaultType.DEPENDENCY_TIMEOUT: {
            "immediate": [
                "1. 开启降级开关: `curl -X POST config-server/api/toggles/payment_fallback/enable`",
                "2. 熔断异常依赖: Hystrix 强制开启熔断",
                "3. 扩容下游服务: `kubectl scale deployment {dependency} --replicas=5`"
            ],
            "short_term": [
                "1. 检查下游服务健康状态和资源使用",
                "2. 优化超时配置: 区分读/写超时（readTimeout/writeTimeout）",
                "3. 添加重试退避策略（指数退避 + 抖动）"
            ],
            "long_term": [
                "1. 实施混沌工程，定期验证降级策略有效性",
                "2. 引入服务网格（Istio）实现智能路由和熔断",
                "3. 构建依赖容灾体系（多活 + 自动切换）"
            ],
            "estimated_time": "5-15 分钟"
        },
        FaultType.UNKNOWN: {
            "immediate": [
                "1. 收集完整现场: `kubectl logs {service} --previous > /tmp/incident.log`",
                "2. 保存线程转储: `jstack {pid} > /tmp/thread_dump.txt`",
                "3. 触发值班升级，启动 War Room"
            ],
            "short_term": [
                "1. 回滚最近变更: `kubectl rollout undo deployment/{service}`",
                "2. 扩大监控范围，检查基础设施层（网络/磁盘/节点）",
                "3. 联系相关服务负责人联合排查"
            ],
            "long_term": [
                "1. 完善监控覆盖，补充缺失的观测指标",
                "2. 建立更完善的故障模式库",
                "3. 实施自动化诊断能力迭代"
            ],
            "estimated_time": "未知"
        }
    }
    
    def __init__(self):
        super().__init__("RemediationAgent")
        
    def analyze(self, alert, logs, metrics, topology, history) -> Tuple[FaultType, float, List[Dict]]:
        raise NotImplementedError("RemediationAgent 使用 generate_remediation 方法")
    
    def generate_remediation(self, alert: Alert, root_cause: FaultType, 
                            affected_services: List[str]) -> Tuple[List[str], str]:
        """
        生成修复建议
        
        返回: (修复步骤列表, 预计修复时间)
        """
        self._log_reasoning(f"为 {root_cause.value} 生成修复方案")
        
        template = self.REMEDIATION_TEMPLATES.get(root_cause, self.REMEDIATION_TEMPLATES[FaultType.UNKNOWN])
        
        # 填充模板变量
        namespace = alert.namespace
        service = alert.service
        
        steps = []
        steps.append("【立即执行 (P0)】")
        for step in template["immediate"]:
            steps.append(step.format(service=service, namespace=namespace, dependency="dependency-service"))
        
        steps.append("\\n【短期修复 (P1)】")
        for step in template["short_term"]:
            steps.append(step.format(service=service, namespace=namespace))
        
        steps.append("\\n【长期优化】")
        for step in template["long_term"]:
            steps.append(step.format(service=service, namespace=namespace))
        
        # 添加影响范围说明
        if affected_services:
            steps.append(f"\\n【影响范围】")
            steps.append(f"主要受影响服务: {', '.join(affected_services)}")
            steps.append(f"建议按依赖顺序逐一修复，避免二次级联")
        
        return steps, template["estimated_time"]


# ==============================================================================
# 主控制器 - 编排多 Agent 协作
# ==============================================================================

class DiagnosisOrchestrator:
    """
    诊断编排器 - 协调多个 Agent 并行工作，执行完整诊断流程
    """
    
    def __init__(self):
        self.mock_generator = MockDataGenerator()
        self.agents = {
            "log": LogAnalysisAgent(),
            "metrics": MetricsCorrelationAgent(),
            "knowledge": KnowledgeGraphAgent(),
            "topology": TopologyAgent()
        }
        self.root_cause_agent = RootCauseAgent()
        self.remediation_agent = RemediationAgent()
        self.diagnosis_history = []
        
    def diagnose(self, fault_type: Optional[FaultType] = None) -> DiagnosisResult:
        """
        执行完整诊断流程
        
        流程:
        1. 生成/接收告警
        2. 并行触发各 Agent 分析
        3. 根因推理 Agent 投票决策
        4. 修复建议 Agent 生成方案
        5. 组装完整诊断报告
        """
        print("=" * 80)
        print("🚀 云原生多 Agent 智能故障诊断系统启动")
        print("=" * 80)
        
        # 步骤 1: 生成模拟告警和数据
        print("\\n📡 步骤 1: 数据采集")
        print("-" * 40)
        
        alert = self.mock_generator.generate_alert(fault_type)
        # 确定真实故障类型（用于生成对应数据）
        true_fault = fault_type or self._infer_fault_from_alert(alert)
        
        logs = self.mock_generator.generate_logs(alert, true_fault)
        metrics = self.mock_generator.generate_metrics(alert, true_fault)
        
        print(f"告警 ID: {alert.id}")
        print(f"服务: {alert.service} | 指标: {alert.metric}")
        print(f"当前值: {alert.current_value} | 阈值: {alert.threshold}")
        print(f"严重级别: {alert.severity.value.upper()}")
        print(f"日志条数: {len(logs)} | 指标点数: {len(metrics)}")
        
        # 步骤 2: 并行 Agent 分析
        print("\\n🔍 步骤 2: 多 Agent 并行分析")
        print("-" * 40)
        
        agent_results = self._parallel_analysis(alert, logs, metrics)
        
        # 步骤 3: 根因推理（投票决策 + 长链推理）
        print("\\n🧠 步骤 3: 根因推理（多 Agent 投票 + 长链推理）")
        print("-" * 40)
        
        root_cause, confidence, reasoning_chain, vote_details = self.root_cause_agent.vote_and_reason(
            alert, agent_results, logs, metrics, self.mock_generator.topology
        )
        
        print("推理链:")
        for step in reasoning_chain:
            print(f"  {step}")
        
        print(f"\\n投票详情:")
        print(f"  加权得分: {vote_details['weighted_scores']}")
        print(f"  Agent 一致性: {vote_details['consistency']}")
        print(f"  支持 Agent: {vote_details['supporting_agents']}")
        print(f"  反对 Agent: {vote_details['dissenting_agents']}")
        
        # 步骤 4: 影响范围分析
        print("\\n🌐 步骤 4: 影响范围分析")
        print("-" * 40)
        
        affected_services = self._analyze_impact(alert, root_cause, self.mock_generator.topology)
        print(f"根因服务: {alert.service}")
        print(f"受影响服务: {affected_services}")
        print(f"拓扑深度: {self._get_service_depth(alert.service)}")
        
        # 步骤 5: 生成修复建议
        print("\\n🔧 步骤 5: 生成修复建议")
        print("-" * 40)
        
        remediation_steps, estimated_time = self.remediation_agent.generate_remediation(
            alert, root_cause, affected_services
        )
        
        for step in remediation_steps:
            print(f"  {step}")
        
        # 组装结果
        result = DiagnosisResult(
            alert_id=alert.id,
            root_cause=root_cause,
            confidence=confidence,
            affected_services=affected_services,
            evidence_chain=self._compile_evidence(agent_results),
            remediation_steps=remediation_steps,
            estimated_fix_time=estimated_time,
            agent_votes={k: (v[0], v[1]) for k, v in agent_results.items()},
            reasoning_chain=reasoning_chain
        )
        
        self.diagnosis_history.append(result)
        
        # 输出总结
        print("\\n" + "=" * 80)
        print("📋 诊断报告总结")
        print("=" * 80)
        print(f"根因判定: {root_cause.value}")
        print(f"置信度: {confidence:.1%}")
        print(f"预计修复时间: {estimated_time}")
        print(f"建议优先级: {'P0-立即处理' if confidence > 0.8 else 'P1-紧急处理' if confidence > 0.6 else 'P2-持续观察'}")
        print("=" * 80)
        
        return result
    
    def _parallel_analysis(self, alert, logs, metrics) -> Dict[str, Tuple[FaultType, float, List[Dict]]]:
        """并行执行各 Agent 分析"""
        results = {}
        
        with ThreadPoolExecutor(max_workers=4) as executor:
            futures = {
                executor.submit(
                    agent.analyze, 
                    alert, logs, metrics, 
                    self.mock_generator.topology, 
                    self.mock_generator.historical_cases
                ): name 
                for name, agent in self.agents.items()
            }
            
            for future in as_completed(futures):
                agent_name = futures[future]
                try:
                    fault_type, confidence, evidence = future.result()
                    results[agent_name] = (fault_type, confidence, evidence)
                    print(f"  ✅ {agent_name}: {fault_type.value} (置信度 {confidence:.3f})")
                except Exception as e:
                    print(f"  ❌ {agent_name}: 分析失败 - {str(e)}")
                    results[agent_name] = (FaultType.UNKNOWN, 0.0, [{"error": str(e)}])
        
        return results
    
    def _infer_fault_from_alert(self, alert: Alert) -> FaultType:
        """从告警推断故障类型（用于模拟数据生成）"""
        metric_map = {
            "heap_usage_percent": FaultType.MEMORY_LEAK,
            "connection_pool_pending": FaultType.DB_CONNECTION_POOL_EXHAUSTED,
            "cache_hit_ratio": FaultType.CACHE_FAILURE,
            "consumer_lag": FaultType.MESSAGE_QUEUE_BACKLOG,
            "dependency_timeout_rate": FaultType.DEPENDENCY_TIMEOUT
        }
        return metric_map.get(alert.metric, FaultType.UNKNOWN)
    
    def _analyze_impact(self, alert: Alert, root_cause: FaultType, topology: Dict[str, ServiceNode]) -> List[str]:
        """分析故障影响范围"""
        affected = [alert.service]
        
        if alert.service in topology:
            node = topology[alert.service]
            # 添加直接依赖
            affected.extend(node.dependencies)
            # 添加上游受影响服务（级联）
            if root_cause in [FaultType.DEPENDENCY_TIMEOUT, FaultType.DB_CONNECTION_POOL_EXHAUSTED, FaultType.CACHE_FAILURE]:
                affected.extend(node.upstream)
        
        return list(set(affected))
    
    def _get_service_depth(self, service: str) -> int:
        """获取服务在拓扑中的深度"""
        agent = TopologyAgent()
        return agent._calculate_depth(service, self.mock_generator.topology)
    
    def _compile_evidence(self, agent_results: Dict) -> List[Dict]:
        """编译各 Agent 的证据"""
        evidence = []
        for agent_name, (_, _, agent_evidence) in agent_results.items():
            evidence.append({
                "source_agent": agent_name,
                "evidence": agent_evidence[0] if agent_evidence else {}
            })
        return evidence
    
    def export_report(self, result: DiagnosisResult, filepath: str = None) -> str:
        """导出诊断报告为 JSON"""
        report = result.to_dict()
        report["system_info"] = {
            "topology_nodes": len(self.mock_generator.topology),
            "historical_cases": len(self.mock_generator.historical_cases),
            "diagnosis_time": datetime.now().isoformat()
        }
        
        json_str = json.dumps(report, indent=2, ensure_ascii=False)
        
        if filepath:
            with open(filepath, 'w', encoding='utf-8') as f:
                f.write(json_str)
            print(f"\\n📄 报告已保存: {filepath}")
        
        return json_str


# ==============================================================================
# 演示执行
# ==============================================================================

def run_demo():
    """运行完整演示"""
    orchestrator = DiagnosisOrchestrator()
    
    print("\\n" + "🔥" * 40)
    print("场景演示: 模拟生产环境故障诊断")
    print("🔥" * 40)
    
    # 演示 1: 内存泄漏
    print("\\n\\n" + "█" * 80)
    print("演示 1: Java 服务内存泄漏 (Memory Leak)")
    print("█" * 80)
    result1 = orchestrator.diagnose(FaultType.MEMORY_LEAK)
    
    # 演示 2: 数据库连接池耗尽
    print("\\n\\n" + "█" * 80)
    print("演示 2: 数据库连接池耗尽 (DB Connection Pool Exhausted)")
    print("█" * 80)
    result2 = orchestrator.diagnose(FaultType.DB_CONNECTION_POOL_EXHAUSTED)
    
    # 演示 3: 缓存故障
    print("\\n\\n" + "█" * 80)
    print("演示 3: Redis 缓存集群故障 (Cache Failure)")
    print("█" * 80)
    result3 = orchestrator.diagnose(FaultType.CACHE_FAILURE)
    
    # 导出报告
    print("\\n\\n" + "💾" * 40)
    print("导出诊断报告")
    print("💾" * 40)
    
    report1 = orchestrator.export_report(result1, "/tmp/diagnosis_report_1.json")
    report2 = orchestrator.export_report(result2, "/tmp/diagnosis_report_2.json")
    report3 = orchestrator.export_report(result3, "/tmp/diagnosis_report_3.json")
    
    # 打印最终 JSON 报告示例
    print("\\n示例 JSON 报告 (Report 1):")
    print(report1[:1500] + "...")
    
    return orchestrator, [result1, result2, result3]


if __name__ == "__main__":
    orchestrator, results = run_demo()

# with open('/mnt/agents/output/cloud_native_diagnosis_system.py', 'w', encoding='utf-8') as f:
#     f.write(code)

# print("✅ 代码已保存到 /mnt/agents/output/cloud_native_diagnosis_system.py")
# print(f"文件大小: {len(code)} 字符")