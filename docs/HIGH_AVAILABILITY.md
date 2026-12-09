# 高可用部署（Kubernetes 多副本）

本文描述如何在 Kubernetes 上用 **3 个副本**部署 QueQiao-Router，做到「审计库单写者、
流量只打到写者、故障秒级接管」，并给出可直接套用的 YAML、探针、共享存储要求与运维手册。

适用前提：

- 三个节点/三个副本共享同一个审计库文件（NFS 或块设备）；
- 对外通过一个固定 IP（MetalLB LoadBalancer、外部 LB 或既有 VIP）访问；
- 不需要「三台同时写审计」——审计库是单写者资源，这一点无法通过增加副本解决。

---

## 1. 工作原理

### 1.1 为什么是单写者

审计库是 Turso 本地格式（SQLite 兼容）。进程在打开库文件时会对它加**跨进程排他锁**
（`fcntl` 写锁）并持有到进程退出：

```
第二个进程 open 同一个 record.db
  → Locking error: Failed locking file '...'. File is locked by another process
```

这和是否使用网络文件系统无关，本地磁盘上同样如此。所以「3 个副本共享一个库」只能表现为
**1 个写者 + 2 个待命者**。

### 1.2 选主 = 文件锁，就绪 = 是否持锁

| 状态 | 含义 | `/health` | `/ready` | 是否进 Service |
| :--- | :--- | :--- | :--- | :--- |
| `attached` | 持有库锁，正常写审计 | 200 | **200** | 是（唯一入口） |
| `standby` | 处于待命：进程活着、配置已加载、**不写审计**，每 `AUDIT_DB_RETRY_SEC` 秒尝试接管 | 200 | 503 | 否 |
| `starting` | 还没开始监听（首次迁移大库时可能持续数分钟） | 探针失败 | 探针失败 | 否 |

关键点：**就绪探针挂在 `/ready` 上，而 `/ready` 只在持有库锁时返回 200**。于是
Kubernetes 的 Service/Endpoints 天然只包含「当前写审计的那个 pod」，
「谁写审计」和「谁接流量」由同一个事实决定，不可能错位。

```
                  ┌──────── Service: 10.0.0.100 (MetalLB) ────────┐
                  │            endpoints = 只有 Ready 的 pod        │
                  ▼                                               ▼
            [ pod-0 ]                                          [ pod-1 / pod-2 ]
         /ready = 200  ← 持有 record.db 独占锁                /ready = 503（待命）
         接流量 + 写审计                                     进程活着、配置已热加载、
                                                             每 N 秒重试接管
```

### 1.3 三个典型时序

**正常启动**

```
3 个 pod 同时启动 → 都先经历 starting（初始化配置/DB）
                    ├─ 抢到锁的那个：attached → /ready 200 → 进入 Service
                    └─ 其余两个：standby → /ready 503 → 留在 Service 外待命
```

**持有者故障（pod 被杀 / 节点宕机 / OOM）**

```
1. 进程消失 → 内核释放库锁
2. 某个 standby 的下一次重试成功 → 200ms 内挂载 → /ready 200
3. Endpoints 更新（readiness periodSeconds=2）→ 流量切过去
实测：约 1~2 秒（取决于重试周期落在哪一刻，最坏 ≈ AUDIT_DB_RETRY_SEC + 2s）
```

**Pod 优雅重启（滚动发布 / 手动删除）**

```
1. SIGTERM → 网关进入优雅关闭：排空在途请求、flush 审计队列；
   最长 SHUTDOWN_DEADLINE_SECS（默认 8s）后强制退出
2. 锁释放 → 新的 pod 接管
3. 这个窗口里没有 Ready 的 pod，客户端会看到连接失败（见 §7 升级）
```

### 1.4 为什么不用「分布式锁 / 选主组件」

不需要 Redis、etcd、ZooKeeper 或 k8s Lease：

- OS 文件锁已经是一个**不会脑裂**的仲裁者：网络分区时，只有真正持锁的进程能写；
- 引入第二套选主会带来「锁和实际写者不一致」的新故障模式；
- 代价是切换时有一个**锁交接**的串行点，这无法避免——同一时刻只能有一个写者。

---

## 2. 组件清单

| 资源 | 作用 |
| :--- | :--- |
| `PersistentVolume` / `PersistentVolumeClaim`（RWX） | 共享审计库与归档（NFS / 块设备） |
| `ConfigMap` | `config.yaml`（也可继续用共享盘上的配置目录） |
| `Deployment`（replicas=3） | 三个副本，靠 `topologySpreadConstraints` 分散到三台机器 |
| `Service`（LoadBalancer 或 NodePort） | 固定 VIP，只把流量发给 Ready 的 pod |
| MetalLB / 外部 LB / 既有 VIP | 提供那个固定 IP（见 §4） |
| （可选）Prometheus | 抓 `/metrics`，看 `db_write_dropped` 等 |

---

## 3. 完整 YAML

以下 YAML 用 `10.0.0.100` 作为 VIP、`10.0.0.5:/export/queqiao` 作为 NFS 导出，请按实际替换。

### 3.1 命名空间与共享存储

```yaml
apiVersion: v1
kind: Namespace
metadata:
  name: queqiao
---
apiVersion: v1
kind: PersistentVolume
metadata:
  name: queqiao-audit
spec:
  capacity:
    storage: 100Gi
  accessModes: ["ReadWriteMany"]
  persistentVolumeReclaimPolicy: Retain
  storageClassName: ""
  nfs:
    server: 10.0.0.5
    path: /export/queqiao
  mountOptions:
    - hard
    - nfsvers=4.1
    - rsize=1048576
    - wsize=1048576
    - noatime
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: queqiao-audit
  namespace: queqiao
spec:
  accessModes: ["ReadWriteMany"]
  storageClassName: ""
  volumeName: queqiao-audit
  resources:
    requests:
      storage: 100Gi
```

> 只有写者会真正写，待命者每 `AUDIT_DB_RETRY_SEC` 秒做一次只读探测（元数据量级）。
> 但 `accessModes` 必须是 `ReadWriteMany`，否则另外两个 pod 挂不上。

> **镜像版本要求**：就绪门控依赖 `GET /ready`（本文档同一提交引入）。
> 更早的镜像只有 `/health`，standby 也返回 200，无法区分写者，**不能**直接套用本方案。
> 若暂时无法升级镜像，只能用 busybox sidecar 跑
> `wget -qO- http://127.0.0.1:8000/health | grep -q '"audit":"attached"'` 作为 exec 探针，
> 能用但多一个容器，升级镜像后请换回 `/ready`。

### 3.2 配置

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: queqiao-config
  namespace: queqiao
data:
  config.yaml: |
    openai_clients:
      - name: "qwen"
        api_key: "sk-xxx"
        base_url: "http://10.0.0.21:8000/v1"
        model_match: { type: "keyword", value: ["qwen"] }
    audit_log:
      enabled: true
      content: true
      raw_data: true
```

> 配置热更新：ConfigMap 更新后 kubelet 会原子替换挂载文件，网关的 inotify 可能收不到事件，
> 但配置管理器有 30s 的 `(mtime, size)` 轮询兜底，最多半分钟内生效。
> **改坏了会怎样**：ConfigMap 语法错误时进程重启会 `Failed to load configuration` 并崩溃
> （`CrashLoopBackOff` 会波及所有副本），改之前先 `kubectl apply --dry-run=server` 或先在
> 测试命名空间验证。

### 3.3 Deployment

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: queqiao-router
  namespace: queqiao
spec:
  replicas: 3
  # 见 §7：readiness 门控下「永远只有 1 个 Ready」，滚动更新会卡死，所以用 Recreate
  strategy:
    type: Recreate
  selector:
    matchLabels:
      app: queqiao-router
  template:
    metadata:
      labels:
        app: queqiao-router
    spec:
      terminationGracePeriodSeconds: 30
      # 用非 root 运行且日志卷是 emptyDir 时，这行让 kubelet 把卷 chown 给该组：
      # securityContext:
      #   fsGroup: 1000
      # 三个副本分散到三台机器：单节点故障不能让整个集群失去写者
      topologySpreadConstraints:
        - maxSkew: 1
          topologyKey: kubernetes.io/hostname
          whenUnsatisfiable: DoNotSchedule
          labelSelector:
            matchLabels:
              app: queqiao-router
      containers:
        - name: gateway
          image: ghcr.io/timemobius/queqiao-router:latest
          imagePullPolicy: IfNotPresent
          workingDir: /app
          ports:
            - name: http
              containerPort: 8000
          env:
            # 【必须】不设置的话默认是 ./logs/record.db，库会落进日志卷
            - name: RECD_PATH
              value: "sqlite:/data/record.db"
            # 【必须】让抢不到锁的副本以 standby 起服，而不是崩溃重启
            - name: AUDIT_DB_STANDBY
              value: "1"
            # 待命者重试间隔：越小切换越快，NFS 上不建议低于 1
            - name: AUDIT_DB_RETRY_SEC
              value: "2"
            # 收到 SIGTERM 后最长等待时间（默认 8s），要小于 terminationGracePeriodSeconds
            - name: SHUTDOWN_DEADLINE_SECS
              value: "8"
            - name: TZ
              value: "Asia/Shanghai"
            - name: RUST_LOG
              value: "info"
          volumeMounts:
            - name: audit
              mountPath: /data
            - name: config
              mountPath: /app/config
              readOnly: true
            - name: logs
              mountPath: /app/logs
          resources:
            requests:
              cpu: "1"
              memory: "512Mi"
            limits:
              memory: "2Gi"
          # 首次启动可能要等大库 schema 探测/迁移，窗口给足
          startupProbe:
            tcpSocket:
              port: http
            periodSeconds: 5
            failureThreshold: 60      # 最多 5 分钟
          # 只探「进程还在监听」，不探审计库：待命 pod 也必须活着
          livenessProbe:
            tcpSocket:
              port: http
            periodSeconds: 10
            failureThreshold: 6
          # 【核心】只有持有审计库的 pod 才 Ready，Service 只导流给它
          readinessProbe:
            httpGet:
              path: /ready
              port: http
            periodSeconds: 2
            timeoutSeconds: 2
            failureThreshold: 2
            successThreshold: 1
          # 镜像默认以 root 运行。若 NFS 导出开了 root_squash，把下面两处
          # 一起取消注释，并把 uid/gid 换成导出允许写入的值（见 §6）。
          # 注意 fsGroup 要在 Pod 级、runAsUser 在容器级。
          # securityContext:
          #   runAsUser: 1000
          #   runAsGroup: 1000
      volumes:
        - name: audit
          persistentVolumeClaim:
            claimName: queqiao-audit
        - name: config
          configMap:
            name: queqiao-config
        # 日志走 emptyDir：每个 pod 一份，避免三个进程往同一个按天文件里交错写
        - name: logs
          emptyDir: {}
```

### 3.4 Service（MetalLB 提供 VIP）

```yaml
apiVersion: v1
kind: Service
metadata:
  name: queqiao-router
  namespace: queqiao
  annotations:
    # MetalLB 固定 IP；没装 MetalLB 时删掉这行，改用 NodePort（见 §4）
    metallb.universe.tf/loadBalancerIPs: 10.0.0.100
spec:
  type: LoadBalancer
  # Local：只发给「本节点有 Ready pod」的节点，保留客户端真实 IP（审计需要）
  externalTrafficPolicy: Local
  selector:
    app: queqiao-router
  ports:
    - name: http
      port: 80
      targetPort: http
```

---

## 4. 流量入口与 VIP

### 方案 A：MetalLB（推荐）

上面的 Service 即可。MetalLB L2 模式会在**有 Ready endpoint 的节点**上宣告 VIP，
切换时重新宣告（gratuitous ARP），行为与 keepalived 类似但不需要额外配置。

- `externalTrafficPolicy: Local`：保留真实客户端 IP（审计库的 `IP` 字段）；
  只有 leader 所在节点宣告 VIP，流量直达 pod。
- `externalTrafficPolicy: Cluster`：任意节点都可宣告；跨节点转发时源地址会被 SNAT 成节点 IP，
  **审计里的客户端 IP 就不准了**，一般不要用（同节点转发时仍保留真实 IP，所以问题是间歇性的，更难排查）。

### 方案 B：已有 VIP 设备 / 外部负载均衡

```yaml
spec:
  type: NodePort
  externalTrafficPolicy: Local
  ports:
    - name: http
      port: 80
      targetPort: http
      nodePort: 30080
```

外部 LB / keepalived 把 VIP 指向三台的 `30080`，健康检查用 **`GET /ready`**：
只有 leader 所在节点返回 200，LB 自然只把流量发过去。**不要用 `/health` 做健康检查**——
standby 的 `/health` 也是 200，会把流量打到不写审计的 pod 上。

### 方案 C：Ingress

```yaml
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: queqiao
  namespace: queqiao
spec:
  rules:
    - host: gateway.example.com
      http:
        paths:
          - path: /
            pathType: Prefix
            backend:
              service:
                name: queqiao-router
                port:
                  number: 80
```

Ingress 也必须指向上面的 Service（由 readiness 过滤 endpoints），不要直接指向 pod。

---

## 5. 探针速查

| 探针 | 路径 | 期望 | 说明 |
| :--- | :--- | :--- | :--- |
| `startupProbe` | TCP 8000 | 端口监听 | 大库首次迁移可达数分钟；失败会重启 pod |
| `livenessProbe` | TCP 8000 | 端口监听 | 不能用 `/health`：配置坏掉时它会 503，导致全集群一起重启 |
| `readinessProbe` | `GET /ready` | 200 | **唯一**决定是否进 Service 的探针 |
| （人工/外部 LB） | `GET /ready` | 200 | 外部 LB 的健康检查也用这个 |

接口语义：

```bash
# leader
$ curl -s http://10.0.0.100/ready
{"status":"ready","audit":"attached"}

# standby（同一个 pod 的 /health 仍然是 200，所以它不会被重启）
$ curl -s http://<pod-ip>:8000/ready
{"status":"not-ready","audit":"standby",
 "hint":"another instance holds the audit database; this pod takes over automatically once that lock is released"}
$ curl -s http://<pod-ip>:8000/health
{"status":"ok","config":"ok","audit":"standby","config_generation":3,"config_failures":0}
```

---

## 6. 共享存储要求

| 项 | 要求 |
| :--- | :--- |
| 协议 | **NFSv4.1+**（NFSv3 依赖 lockd/statd，跨节点排他锁更容易出问题）；iSCSI 块设备更稳 |
| 挂载选项 | `hard`，**绝对不要 `nolock`**；`mountOptions` 里不要加 `soft` |
| 访问模式 | `ReadWriteMany` |
| 属主/权限 | 三个节点的 uid/gid 必须一致；NFS 导出若开了 `root_squash`，pod 必须 `runAsUser` 成可写 uid |
| 目录内容 | `record.db`、`record.db-wal`、`record.db.v8-migrate.lock`、`audit_aggregates.db`、归档 `record_YYYYMM*.db` |
| 空间 | 至少预留 2 倍审计库大小（迁移时的 `.bak`/`.v8-target` 会临时占用） |

> **WAL 与网络文件系统**：库在运行时会带 `record.db-wal`，而 SQLite 官方不保证 WAL 在
> 网络文件系统上的行为。单写者 + `hard` 挂载在多数环境可用，但如果可用性要求高，
> 建议把审计库放在只挂给 leader 的块设备（iSCSI）上，或接受「审计可容忍少量丢失」。

---

## 7. 升级、扩缩容与「1/3 Ready」

### 7.1 为什么永远是 1/3 Ready

`kubectl get pods` 会显示：

```
NAME                              READY   STATUS    RESTARTS
queqiao-router-6c9f...-abcde      1/1     Running   0     ← leader
queqiao-router-6c9f...-fghij      0/1     Running   0     ← standby（正常）
queqiao-router-6c9f...-klmno      0/1     Running   0     ← standby（正常）
```

**这是设计状态，不是故障。** 监控请用：

```bash
kubectl -n queqiao get endpoints queqiao-router     # 应该只有 1 个 IP
kubectl -n queqiao get pods -l app=queqiao-router -o wide
```

### 7.2 为什么用 `strategy: Recreate`

Deployment 判断「可用副本」用的是 Ready 数量。本方案稳态只有 1 个 Ready，
而滚动更新缩容旧 ReplicaSet 的条件是
`可用副本数 - minAvailable > 0`，其中 `minAvailable = replicas - maxUnavailable`：

- `maxUnavailable: 0/1/2` → `minAvailable ≥ 1` → `1 - 1 = 0`，**永远缩不掉旧 pod，滚动更新卡死**；
- `maxUnavailable: 3` → `minAvailable = 0` → 能推进，但每一步都可能先把写者打掉，
  等于「分多次的 Recreate」，还更慢。

所以：`strategy: Recreate`。代价是发布时有一小段计划内中断：

```
t0  旧 pod 收到 SIGTERM，优雅关闭（通常 <1s，最长 8s）
t1  三个新 pod 启动，其中一个在 1~3s 内拿到锁并 Ready
t2  MetalLB 重新宣告 VIP，流量恢复
合计：约 5~10 秒
```

### 7.3 想要近零中断的升级

用**手工逐 pod 替换**（先删待命者，最后删 leader）：

```bash
# 1) 先确认当前 leader 是哪个 pod
LEADER=$(kubectl -n queqiao get endpoints queqiao-router \
         -o jsonpath='{.subsets[0].addresses[0].targetRef.name}')

# 2) 逐个删掉非 leader 的 pod（它们会被 ReplicaSet 用新镜像重建）
kubectl -n queqiao get pods -l app=queqiao-router \
  -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' \
  | grep -v "$LEADER" | xargs -r kubectl -n queqiao delete pod

# 3) 等两个新 pod 就绪（standby，0/1 Ready 即可）
#    此时再删 leader：新 pod 会在 1~3s 内接管，只有极短的端点空窗
kubectl -n queqiao delete pod "$LEADER"
```

> 局限：切换瞬间**在途的 SSE 流会断**（客户端需要重试）。单写者架构无法避免。

### 7.4 扩缩容

- **不建议用 HPA**：待命 pod 没有流量，CPU 极低，HPA 会试图缩容——
  一旦缩到 1 个副本，节点故障就没有可接管的实例了。
- 副本数 = 3 是「一台在任 + 两台热备」；再加副本只增加热备数量，不增加吞吐
  （吞吐上限由唯一写者和共享存储决定）。
- 缩容前先确认被删的 pod 不是 leader（`kubectl get endpoints`）。

---

## 8. 日志

- **stdout**：镜像里的控制台层会输出全部日志，`kubectl logs` / Loki / ES 直接采。
- **`/app/logs`**：按天分文件（`info.YYYY-MM-DD.log` 等），上面 YAML 用的是 `emptyDir`，
  每个 pod 一份，pod 重建即丢——审计明细以数据库为准，文件日志只用于排障。

如果一定要像原来那样**三个 pod 写同一个网络盘日志目录**，注意：

- 三个进程会**交错写同一个按天文件**，也没有跨进程的文件锁保护；
- 保留策略（按天数删除）会在三台之间互相覆盖删除。

要共享又不想交错，用「同一 PVC + 每 pod 子目录」：

```yaml
          env:
            - name: POD_NAME
              valueFrom:
                fieldRef:
                  fieldPath: metadata.name
          volumeMounts:
            - name: audit
              mountPath: /data
            - name: logs
              mountPath: /app/logs
              subPathExpr: logs/$(POD_NAME)   # 每个 pod 一个子目录
```

（此时 `logs` 卷指共享 PVC，kubelet 会自动创建子目录。）

---

## 9. 运维手册

### 9.1 部署后的验收

```bash
# 1) endpoints 只有一个（= 只有一个写者）
kubectl -n queqiao get endpoints queqiao-router

# 2) 通过 VIP 访问
curl -s http://10.0.0.100/health
# {"status":"ok","config":"ok","audit":"attached",...}

# 3) 发一条请求，确认审计落库（id 递增）
curl -s http://10.0.0.100/v1/models >/dev/null
kubectl -n queqiao exec deploy/queqiao-router -- \
  sh -c 'ls -l /data/record.db*'          # 镜像内有 sh
```

### 9.2 故障演练

```bash
# A. 杀掉 leader，观察切换（期望 1~3s 恢复）
LEADER=$(kubectl -n queqiao get endpoints queqiao-router \
         -o jsonpath='{.subsets[0].addresses[0].targetRef.name}')
kubectl -n queqiao delete pod "$LEADER"
watch -n1 'curl -s -m1 -o /dev/null -w "%{http_code}\n" http://10.0.0.100/health'

# B. 模拟节点故障（把 leader 所在节点设为不可调度并驱逐）
NODE=$(kubectl -n queqiao get pod "$LEADER" -o jsonpath='{.spec.nodeName}')
kubectl drain "$NODE" --ignore-daemonsets --delete-emptydir-data
# 期望：leader 在别的节点重建，其余副本不受影响

# C. 演练「旧 pod 还没退干净」的重叠窗口
kubectl -n queqiao delete pod "$LEADER" --grace-period=30   # 故意慢停
kubectl -n queqiao logs -f deploy/queqiao-router | grep -E "standby|promoted"
# 期望：新 pod 先 "starting in standby mode"，锁释放后 "promoted from standby to active"
```

### 9.3 排障表

| 现象 | 可能原因 | 处理 |
| :--- | :--- | :--- |
| 只有 0/3 Ready | 没有任何 pod 能建库：NFS 不可写、uid 不匹配、`root_squash` | 看 pod 日志里的 `Locking`/`Permission denied`；核对 `runAsUser` 与导出权限 |
| 1/3 Ready，另两个 0/1 | **正常**（待命者） | 无需处理；看 `/ready` 与日志确认在 standby |
| 全部 `CrashLoopBackOff` | 配置语法错误（启动即 panic） | `kubectl logs --previous`；修 ConfigMap |
| VIP 无响应 | Service 没有 Ready endpoint | `kubectl get endpoints`；`kubectl describe svc` |
| 切换要几十秒 | `AUDIT_DB_RETRY_SEC` 太大，或旧 pod 卡在 flush | 降到 1~2；看 `SHUTDOWN_DEADLINE_SECS` 与日志 |
| 审计接口 503 | 请求打到了 standby pod（直连 pod IP / 健康检查配错） | 只通过 Service/VIP 访问；LB 健康检查改用 `/ready` |
| `db_write_dropped` 持续增长 | 有 pod 在 standby 期间仍收到流量 | 检查 Service selector 与 `externalTrafficPolicy` |
| pod 起来很慢（数分钟） | 大库首次 schema 探测/迁移 | 属正常；`startupProbe.failureThreshold` 调到 60+ |

### 9.4 常用命令

```bash
kubectl -n queqiao get pods -o wide
kubectl -n queqiao get endpoints queqiao-router
kubectl -n queqiao logs deploy/queqiao-router --tail=200
kubectl -n queqiao exec deploy/queqiao-router -- sh -c 'du -sh /data/*'
kubectl -n queqiao port-forward svc/queqiao-router 8000:80   # 临时本地访问
```

---

## 10. 与裸机 keepalived 方案的对照

| 维度 | Kubernetes + readiness（本文） | 裸机 + keepalived |
| :--- | :--- | :--- |
| 选主 | 文件锁 | 文件锁（相同） |
| 流量只给写者 | Service endpoints 由 `/ready` 过滤 | keepalived 只在一台节点起进程 |
| VIP 提供者 | MetalLB / LB | VRRP |
| 切换耗时 | 约 2~4s（锁交接 + endpoints 更新） | 3~6s（VRRP 漂移 + 进程启动） |
| 备用机形态 | 热备（进程常驻、配置已加载） | 冷备（进程未启动） |
| 发布中断 | ~5~10s（Recreate），或手工逐 pod 近零中断 | 同样有一次进程重启 |
| 运维复杂度 | 低（无额外进程） | 需要维护 keepalived 与两个脚本 |

---

## 11. 已知边界

1. **单写者**：吞吐上限由 leader + 共享存储决定，加副本不能提升。
2. **切换会断在途流**：SSE 长连接在切换瞬间中断，客户端须重试。
3. **standby 期间的审计会丢**：只有 leader 写库；`db_write_dropped` 可观测。
4. **库在网络存储上**：WAL + `fcntl` 锁依赖 NFS 实现质量；对审计完整性要求极高时改用块设备。
5. **发布必然有一次写者交接**：这是架构决定的，不是实现缺陷。

---

## 附：本文涉及的环境变量

| 变量 | 建议值 | 说明 |
| :--- | :--- | :--- |
| `RECD_PATH` | `sqlite:/data/record.db` | 必须显式设置，否则默认 `./logs/record.db` |
| `AUDIT_DB_STANDBY` | `1` | 抢不到锁时以降级模式起服并后台重试 |
| `AUDIT_DB_RETRY_SEC` | `2` | 待命者重试间隔（1~300） |
| `SHUTDOWN_DEADLINE_SECS` | `8` | SIGTERM 后的强制退出时限；`0` 关闭 |
| `MAX_REQUEST_BODY_BYTES` | 按业务 | 请求体上限 |
| `TZ` | `Asia/Shanghai` | 日志与轮转时刻 |

相关接口：`GET /health`（存活 + 配置状态）、`GET /ready`（就绪：是否持有审计库）、
`/metrics`（Prometheus，含 `db_write_dropped`、`db_write_queue_depth`）。
