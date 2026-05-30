# 脉冲星信号处理微服务集群

基于 Go + Python 的射电天文脉冲星信号处理微服务集群，支持多望远镜数据并行处理。

## 系统架构

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│  API Gateway    │────▶│  Kafka Message  │────▶│  Signal Worker  │
│  (Go Master)    │     │     Bus         │     │  (Python, ×N)   │
└─────────────────┘     └─────────────────┘     └─────────────────┘
          │                       │                        │
          ▼                       ▼                        ▼
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│   MinIO         │     │  InfluxDB       │     │   MinIO         │
│  (FITS Storage) │     │ (Time Series)   │     │ (Results Store) │
└─────────────────┘     └─────────────────┘     └─────────────────┘
```

## 组件说明

### 1. Go 主控服务 (master/)
- **API 层**：Gin 框架提供 RESTful API
- **任务管理**：任务提交、进度查询、结果下载
- **Kafka 生产者**：将任务发布到消息队列
- **MinIO 客户端**：FITS 文件和结果存储
- **InfluxDB 客户端**：时序特征和进度存储

### 2. Python 信号处理 Worker (worker/)
- **Kafka 消费者**：从消息队列获取任务
- **FFT 分析**：快速傅里叶变换检测周期性信号
- **消色散处理**：星际色散校正算法
- **DM-周期图**：生成色散量-周期二维图
- **候选体检测**：SNR 阈值检测脉冲星候选体
- **特征提取**：脉冲轮廓特征参数计算

### 3. 基础设施
- **Kafka**：消息总线，支持多 worker 并行消费
- **MinIO**：对象存储，保存原始 FITS 数据和处理结果
- **InfluxDB**：时序数据库，存储处理进度和信号特征
- **ZooKeeper**：Kafka 集群协调

## 快速开始

### 环境要求
- Docker 20.10+
- Docker Compose 2.0+

### 启动集群

```bash
# 启动所有服务
docker-compose up -d

# 查看服务状态
docker-compose ps
```

### 服务端口
| 服务 | 端口 | 说明 |
|------|------|------|
| Go Master API | 8000 | 主控服务 API |
| MinIO Console | 9001 | 对象存储控制台 |
| InfluxDB UI | 8086 | 时序数据库控制台 |
| Kafka UI | 8080 | Kafka 管理界面 |
| MinIO API | 9000 | 对象存储 API |

### 默认凭据
- **MinIO**: pulsaradmin / pulsaradmin123
- **InfluxDB**: pulsaradmin / pulsaradmin123
  - Token: pulsar-super-token
  - Org: pulsar-org
  - Bucket: pulsar-features

## API 使用说明

### 1. 提交观测任务

```bash
curl -X POST http://localhost:8000/api/v1/tasks \
  -H "Content-Type: application/json" \
  -d '{
    "telescope_id": "FAST-01",
    "source_name": "Crab_Nebula",
    "observation_time": "2024-01-15T10:30:00Z",
    "frequency_mhz": 1400.0,
    "bandwidth_mhz": 200.0,
    "num_channels": 1024,
    "sampling_time_ms": 1.0,
    "duration_sec": 60.0
  }'
```

响应示例：
```json
{
  "task_id": "550e8400-e29b-41d4-a716-446655440000",
  "telescope_id": "FAST-01",
  "source_name": "Crab_Nebula",
  "status": "queued",
  "created_at": "2024-01-15T10:30:00Z"
}
```

### 2. 查询任务列表

```bash
# 所有任务
curl http://localhost:8000/api/v1/tasks

# 按望远镜过滤
curl "http://localhost:8000/api/v1/tasks?telescope_id=FAST-01"
```

### 3. 查询处理进度

```bash
curl http://localhost:8000/api/v1/tasks/{task_id}/progress
```

响应示例：
```json
{
  "task_id": "550e8400-e29b-41d4-a716-446655440000",
  "status": "running",
  "progress": 0.75,
  "message": "Finding candidates in grid",
  "updated_at": "2024-01-15T10:30:15Z"
}
```

### 4. 获取处理结果

```bash
curl http://localhost:8000/api/v1/tasks/{task_id}/result
```

响应示例：
```json
{
  "task_id": "550e8400-e29b-41d4-a716-446655440000",
  "status": "completed",
  "candidates": [
    {
      "task_id": "550e8400-e29b-41d4-a716-446655440000",
      "period_ms": 33.392,
      "dm_pccm3": 56.78,
      "snr": 12.5,
      "width_ms": 2.5,
      "chisq": 125.3
    }
  ],
  "features": {
    "num_candidates": 3,
    "max_snr": 12.5,
    "mean_snr": 8.3
  },
  "completed_at": "2024-01-15T10:31:45Z"
}
```

### 5. 下载结果文件

```bash
# 下载原始 FITS 文件
curl http://localhost:8000/api/v1/tasks/{task_id}/download/fits

# 下载结果 JSON
curl http://localhost:8000/api/v1/tasks/{task_id}/download/result

# 下载 DM-周期图
curl http://localhost:8000/api/v1/tasks/{task_id}/download/plot
```

### 6. 健康检查

```bash
curl http://localhost:8000/api/v1/health
```

## 信号处理算法

### 消色散 (Dedispersion)
使用频率相关的延迟校正公式：
```
t = k × DM × (1/ν_low² - 1/ν_high²)
```
其中 k = 4.148808 × 10³ MHz² pc⁻¹ cm³ s

### FFT 周期检测
对消色散后的时间序列进行快速傅里叶变换，检测显著的周期性信号。

### DM-周期图
在 DM 空间和周期空间进行二维网格搜索，计算每个格点的 SNR，生成 DM-Period 热力图。

### 候选体筛选
- SNR 阈值：默认 6σ
- 局部最大值检测
- 特征参数提取（脉冲宽度、占空比、峰值比等）

## 扩展说明

### 多望远镜并行处理
系统通过 Kafka 的消费者组机制自动实现任务负载均衡，worker 实例可根据数据量动态扩缩容：

```bash
# 扩展到 5 个 worker
docker-compose up -d --scale worker=5
```

### 自定义算法参数
通过环境变量调整处理参数：

```yaml
worker:
  environment:
    - DM_MIN=0.0
    - DM_MAX=2000.0
    - DM_STEP=2.0
    - SNR_THRESHOLD=8.0
    - PERIOD_MIN=1.0
    - PERIOD_MAX=10000.0
```

## 项目结构

```
p72/
├── docker-compose.yml          # 集群编排配置
├── README.md                   # 本文档
├── master/                     # Go 主控服务
│   ├── Dockerfile
│   ├── go.mod
│   ├── cmd/
│   │   └── master/
│   │       └── main.go         # 主入口
│   └── internal/
│       ├── api/                # API 层
│       ├── config/             # 配置管理
│       ├── kafka/              # Kafka 生产者
│       ├── minio/              # MinIO 客户端
│       ├── influxdb/           # InfluxDB 客户端
│       ├── models/             # 数据模型
│       └── task/               # 任务管理
└── worker/                     # Python 信号处理 Worker
    ├── Dockerfile
    ├── requirements.txt
    └── src/
        ├── main.py             # 主入口
        ├── config.py           # 配置管理
        ├── clients/            # 外部客户端
        └── signal_processing/  # 信号处理算法
```

## 监控与运维

### 查看日志
```bash
# 查看主控服务日志
docker-compose logs -f master

# 查看 worker 日志
docker-compose logs -f worker

# 查看 Kafka 日志
docker-compose logs -f kafka
```

### InfluxDB 查询示例
在 InfluxDB UI (http://localhost:8086) 中执行：

```flux
// 查询所有候选体
from(bucket: "pulsar-features")
  |> range(start: -24h)
  |> filter(fn: (r) => r._measurement == "pulsar_candidate")
  |> filter(fn: (r) => r.snr > 6)
  |> yield(name: "candidates")

// 查询任务处理耗时
from(bucket: "pulsar-features")
  |> range(start: -7d)
  |> filter(fn: (r) => r._measurement == "task_progress")
  |> filter(fn: (r) => r.status == "completed")
  |> elapsed()
  |> yield(name: "processing_time")
```

## 停止集群

```bash
# 停止并保留数据
docker-compose down

# 停止并清除所有数据
docker-compose down -v
```
