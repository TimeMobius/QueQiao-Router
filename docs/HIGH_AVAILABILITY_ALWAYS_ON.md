# 高可用部署（三副本常驻 · VIP 跟随审计库写者）

三个 Pod **常驻**（每节点一个），谁拿到审计库文件锁谁写审计，keepalived 用权重把 VIP
跟到那个节点上。切换只发生在「锁 + VIP」这一层，不需要起停 Pod、不依赖 kubectl/API Server。

与 [冷备方案（keepalived notify 起停 Pod）](./HIGH_AVAILABILITY.md) 是二选一：

| | 常驻热备（本文） | 冷备（notify 起停） |
| :--- | :--- | :--- |
| 切换耗时 | **2~4s** | 5~8s（含调度 + 起容器） |
| 依赖 | keepalived + 本机 HTTP + 文件锁 | keepalived + kubectl + API Server + RBAC |
| 重启后角色错位 | 不存在（锁决定一切） | 需要 init 钩子校正 `replicas` |
| 发布影响 | DaemonSet 正常滚动，只有碰到写者那台换人 | 必须按「先备后主」手工顺序 |
| 资源 | 三份常驻（standby 空转，几乎不占 CPU） | 只在主节点占资源 |

---

## 1. 工作原理

### 1.1 单写者

审计库是 Turso 本地格式，进程 `open` 时对库文件加**跨进程排他锁**并持有到退出。
三个 Pod 共享同一个库文件，所以永远只有一个是写者，其余进入 standby：

- 不写审计，但**照常对外服务**（LLM 路由不依赖审计库）；
- 每 `AUDIT_DB_RETRY_SEC` 秒重试一次，锁一释放就接管。

### 1.2 `/health` 的审计状态机

`/health` 的 `audit` 是结构化对象（**只进 body，不影响状态码**）：

```json
"audit": {
  "state": "attached",            // attached | standby | rotating | broken
  "lock": "this_process",         // this_process | another_process | unknown
  "reason": "lock_held",          // lock_held | file_missing | init_failed | rotation_failed
  "attempts": 0,
  "retry_seconds": 2,
  "for_seconds": 210,             // 当前状态持续多久；attached 时省略
  "writer_attached": true,        // 写队列是否真的持有库
  "last_error": "..."
}
```

| `state` | 含义 | 该节点能写审计 | 处置 |
| :--- | :--- | :--- | :--- |
| `attached` | 持锁且在写 | ✅ | 正常 |
| `rotating` | 计划内月度轮转（`seal`→`rename`→新库→`resume`），通常秒级 | 短暂中断 | 正常，**不要让权重掉** |
| `standby` | 没挂上库 | ❌ | `reason=lock_held` 等锁（正常）；`init_failed` 需人处理 |
| `broken` | 挂过库，写队列丢了 store 且不在轮转（轮转失败） | ❌ | **重启 Pod** |

状态码仍然只由**配置文件**决定（200 / 503），审计状态不触发重启、不摘流。

> 镜像要求：需要包含 `rotating` 状态的版本（提交 `91b254e` 起；`b798` 及更早没有）。

### 1.3 判据与权重

节点上的 keepalived 读**本机 Pod** 的 `/health`：

```
state ∈ {attached, rotating}  →  weight +60
其余（standby / broken / 探不到） →  基础权重
```

基础优先级 `100 / 90 / 80`，`weight = 60 > 100-80 = 20`：

```
持锁节点最低 80+60 = 140  >  未持锁节点最高 100
```

所以不管锁落在哪台，VIP 都会收敛过去；锁换主人时，新主人优先级立刻超过旧主人 → 抢占 → VIP 跟过去。

### 1.4 为什么是「VIP 追锁」而不是反过来

文件锁是**崩溃安全的硬约束**（进程一死，内核立刻释放），VIP 是软状态、随时能漂。
让软状态去对齐硬状态，比让应用「收到通知后主动交出锁」少一层依赖和失败路径。

能保证的不变量：

> 任何时刻最多一个写者；VIP 在锁变化后 2~3 秒内跟到写者所在节点；这期间只有「没人有 VIP」，
> 不会出现「VIP 在这台、写者在那台」（唯一例外见 §11）。

---

## 2. 前置条件

### 2.1 镜像

鉴权版 `-c` 镜像，且包含 `rotating` 状态。构建/导入：

```bash
cd /mnt/data/Codes/GPT_API_gemini
git -C QueQiao-Router fetch --tags origin
bash build_multiarch.sh -o ./dist

# 推进私有仓库或直接导入 containerd（每台节点都要，切换时不拉镜像）
ctr -n k8s.io images import dist/queqiao-router-bNNN-c-amd64.tar.gz
```

### 2.2 共享存储

沿用现有映射：一个共享目录，下面有 `config/` 和 `logs/`。

| 项 | 要求 |
| :--- | :--- |
| 协议 | NFSv4.1+（`hard`，**不要 `nolock`**）；iSCSI 块设备更稳 |
| 访问模式 | `ReadWriteMany` |
| 权限 | 三个 Pod 的 uid/gid 与导出允许写入的一致；`root_squash` 时见 §3.2 注释 |
| 目录 | `config/` 与 `logs/` 必须已存在（`subPath` 不会自动创建） |

> **不设置 `RECD_PATH`**：镜像默认 `sqlite:./logs/record.db`，挂载共享盘后库就落在共享路径。
> 不要把 `logs/` 挂成 `emptyDir`。

### 2.3 配置文件

鉴权版里网关和插件读同一个 `./config/config.yaml`，**必须包含 `check_config:` 段**，
否则插件静默退回 passthrough（日志出现 `[check_api_auth] passthrough mode`）。

---

## 3. 部署清单

### 3.1 共享存储

```yaml
apiVersion: v1
kind: PersistentVolume
metadata:
  name: queqiao-shared
spec:
  capacity:
    storage: 200Gi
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
  name: queqiao-shared
  namespace: queqiao
spec:
  accessModes: ["ReadWriteMany"]
  storageClassName: ""
  volumeName: queqiao-shared
  resources:
    requests:
      storage: 200Gi
```

### 3.2 DaemonSet（一节点一 Pod，全部常驻）

```yaml
apiVersion: apps/v1
kind: DaemonSet
metadata:
  name: queqiao-router
  namespace: queqiao
  labels:
    app: queqiao-router
spec:
  selector:
    matchLabels:
      app: queqiao-router
  updateStrategy:
    type: RollingUpdate
    rollingUpdate:
      maxUnavailable: 1        # 逐节点替换；碰到写者那台会换一次主
  template:
    metadata:
      labels:
        app: queqiao-router
    spec:
      # 用节点网络：VIP 流量一跳直达 Pod，不经过 CNI / Service
      hostNetwork: true
      dnsPolicy: ClusterFirstWithHostNet
      terminationGracePeriodSeconds: 15     # > SHUTDOWN_DEADLINE_SECS(8s)
      nodeSelector:
        role: gateway                       # 按实际标签改
      containers:
        - name: gateway
          image: registry.local/queqiao-router:bNNN-c
          imagePullPolicy: IfNotPresent
          workingDir: /app
          ports:
            - name: http
              containerPort: 8000
          env:
            - name: AUDIT_DB_STANDBY
              value: "1"
            - name: AUDIT_DB_RETRY_SEC
              value: "2"
            - name: SHUTDOWN_DEADLINE_SECS
              value: "8"
            - name: TZ
              value: "Asia/Shanghai"
            # 闸门：限制同时在飞的审计库 IO，防止卡死的 syscall 占满 worker
            - name: DB_MAX_INFLIGHT
              value: "32"
            - name: DB_GATE_TIMEOUT_MS
              value: "1000"
          volumeMounts:
            - name: shared
              mountPath: /app/config
              subPath: config
              readOnly: true
            - name: shared
              mountPath: /app/logs
              subPath: logs
          # 内存：鉴权插件的结果缓存预算 4 GiB（进程内硬编码上限）、单请求 body
          # 上限 64 MiB（解析后放大 2~4 倍）、审计写队列 10000 条——三者叠加时
          # 2 GiB 会被击穿。按 32 GiB 留足峰值与 mimalloc 不还页的余量；
          # 如果收紧了 MAX_REQUEST_BODY_BYTES / AUDIT_QUEUE_CAPACITY 可以按比例下调。
          # 注意 limit 不要超过节点可分配内存（留出系统与其它 pod 的余量），
          # 否则 cgroup 限制形同虚设，OOM 会发生在节点层、可能波及其它工作负载。
          resources:
            requests:
              cpu: "1"
              memory: "4Gi"
            limits:
              memory: "32Gi"
          # 大库首次探测/迁移可能几分钟
          startupProbe:
            tcpSocket:
              port: http
            periodSeconds: 5
            failureThreshold: 60
          # 见 §5：只要进程还能回 HTTP（2xx/5xx 都算），就不重启
          livenessProbe:
            exec:
              command:
                - sh
                - -c
                - >-
                  curl -s -o /dev/null -w '%{http_code}' --max-time 5
                  http://127.0.0.1:8000/health | grep -qE '^(2|5)'
            periodSeconds: 10
            timeoutSeconds: 8
            failureThreshold: 3
          # 没有 Service，readiness 不参与导流；用 TCP 只是为了让它保持 Ready
          readinessProbe:
            tcpSocket:
              port: http
            periodSeconds: 5
            failureThreshold: 3
          # securityContext:          # NFS 开了 root_squash 时取消注释
          #   runAsUser: 1000
          #   runAsGroup: 1000
      volumes:
        - name: shared
          persistentVolumeClaim:
            claimName: queqiao-shared
```

> 三个 Pod 都绑各自节点的 `:8000`（`hostNetwork`），不同节点互不冲突。

---

## 4. keepalived

### 4.1 权重脚本 `/usr/local/bin/chk_audit_owner.sh`（chmod 755，root）

```sh
#!/bin/sh
# 只有「本机 Pod 正在写审计（或正在做计划内轮转）」时返回 0 → +60 权重 → 拿 VIP
#
# - /health 在鉴权插件白名单里，不需要 key；
# - 插件不再改写 200，降级信息只在 body 的 auth_upstream 字段；
# - rotating 必须算合格，否则每月月初轮转窗口会白漂一次 VIP。
curl -sS -m 2 http://127.0.0.1:8000/health 2>/dev/null \
  | grep -qE '"state":"(attached|rotating)"'
```

### 4.2 `/etc/keepalived/keepalived.conf`（node-1）

```conf
global_defs {
    router_id qq-gw-01              # 每台不同
    script_user root
    enable_script_security
}

vrrp_script chk_audit_owner {
    script   "/usr/local/bin/chk_audit_owner.sh"
    interval 1
    timeout  2
    fall     2                      # 掉权重慢一点（≈2s），避免抖动
    rise     1                      # 加权重快（≈1s），切换利索
    weight   60                     # 必须大于三台基础优先级之差（100-80=20）
}

vrrp_instance VI_GW {
    state BACKUP
    interface eth0
    virtual_router_id 51
    priority 100                    # 100 / 90 / 80
    advert_int 1
    authentication {
        auth_type PASS
        auth_pass <换成你们的>
    }

    unicast_src_ip 10.0.0.11        # 组播被禁时用 unicast
    unicast_peer {
        10.0.0.12
        10.0.0.13
    }

    virtual_ipaddress {
        10.0.0.10/24 dev eth0
    }

    track_script {
        chk_audit_owner
    }
}
```

**不要加 `nopreempt`**：这套设计里 VIP 就是靠「新写者权重升上来」抢过去的，`nopreempt` 会让 VIP
赖在旧节点，直接破坏不变量。

**不需要任何 notify 脚本**：Pod 一直跑着，没有「起停服务」这个动作。

---

## 5. 探针与生命周期

| 探针 | 类型 | 原因 |
| :--- | :--- | :--- |
| `startupProbe` | `tcpSocket` | 大库首次探测/迁移可能几分钟 |
| `livenessProbe` | `exec` + `curl` | HTTP 503 表示**配置坏了**，此时重启只会 `CrashLoop`（启动会 panic）；而 TCP 探针检测不到进程假死（内核 backlog 仍能握手）。所以要「有响应就算活、没响应才算死」 |
| `readinessProbe` | `tcpSocket` | 没有 Service，不参与导流；保持 Ready 以免影响 DaemonSet 滚动 |

探针与 `/metrics` 的请求**不写访问日志**（`should_skip_access_log` 直接跳过），
所以 standby 进入后不会因为 kubelet 每 10s 探一次就持续刷日志；
standby 的重试日志也只在进入时打一条 `info`，之后降到 `debug`。

停止过程：

```
SIGTERM → 停止接收新连接 → 等在途请求 → flush 审计队列
        → 最长 SHUTDOWN_DEADLINE_SECS(8s) 强制退出 → 内核释放库锁
```

`terminationGracePeriodSeconds: 15` 覆盖这个 8s 上限。

---

## 6. 时序

| 场景 | 过程 | 耗时 |
| :--- | :--- | :--- |
| **写者 Pod 崩溃** | 内核释放锁 → 某 standby ≤2s 接管 → 该节点权重 +60 → 抢占 VIP | **2~4s** |
| **写者节点宕机** | VRRP 3s 判失联；同时别的 Pod 已在抢锁（并行） | **3~5s** |
| **月度轮转** | `state=rotating`，权重不掉，VIP 不动 | 通常 <1s，NFS 上可能几秒 |
| **DaemonSet 滚动升级** | 只有升级到写者所在节点会换一次写者 | 该节点 3~5s |
| **重启 keepalived** | 写者没变，短暂停止通告；恢复后权重最高，抢回 VIP | 1~3s |

启动时三台同时起，谁抢到锁谁当写者，VIP 自动跟过去——**没有「谁是主」的持久状态**，
所以不存在重启后角色错位。

---

## 7. 存储变慢 / 卡死时的行为

审计库读写被全局闸门限制：最多 `DB_MAX_INFLIGHT=32` 个操作同时在飞，等待超过
`DB_GATE_TIMEOUT_MS=1000` 直接返回 `GateTimeout`；重 IO 的维护任务在 `db-maintenance`
专用线程。主 runtime 有 128 个 worker，所以**卡死的 IO 不会把进程拖垮**。

| 程度 | 现象 | `/health` | VIP | 客户端 |
| :--- | :--- | :--- | :--- | :--- |
| 变慢 | 队列积压、批次变慢 | 200 `attached` | 不动 | 无感 |
| 写阻塞 | 队列满（10000）后每条等 5s 丢弃，`db_write_dropped` 上涨 | 200 `attached` | **不动**（对的：换节点也一样写不进去） | 无感 |
| 闸门饱和 | 超出的 DB 操作 1s 内 `GateTimeout` | 200 `attached` | 不动 | 面板审计查询变慢/500，转发不受影响 |

存储恢复后一切自动继续，不需要重启。**这也是不要把存储健康接进 liveness/keepalived 的原因**。

---

## 8. 运维

### 8.1 验收

```bash
NS=queqiao

# 1) 三个 Pod 都 Running（全部 Ready，standby 也是 Ready）
kubectl -n $NS get pods -o wide

# 2) 只有一个节点 attached/rotating，其余 standby
for n in 10.0.0.11 10.0.0.12 10.0.0.13; do
  echo -n "$n: "; curl -s -m2 "http://$n:8000/health" | sed -n 's/.*"state":"\([a-z]*\)".*/\1/p'
done

# 3) VIP 在写者那台
for n in 10.0.0.11 10.0.0.12 10.0.0.13; do
  echo -n "$n: "; ssh "$n" "ip -o addr show | grep -c 10.0.0.100"
done

# 4) 审计库在共享盘
POD=$(kubectl -n $NS get pod -o name | head -1)
kubectl -n $NS exec "$POD" -- sh -c 'ls -l /app/logs/record.db*'
```

### 8.2 演练

```bash
NS=queqiao

# A. 杀写者 Pod：应 2~4s 内换主
LEADER_NODE=""
for n in 10.0.0.11 10.0.0.12 10.0.0.13; do
  curl -s -m2 "http://$n:8000/health" | grep -q '"state":"attached"' && LEADER_NODE="$n"
done
POD=$(kubectl -n $NS get pods --field-selector spec.nodeName="$LEADER_NODE" -o name | head -1)
kubectl -n $NS delete "$POD"
watch -n1 'curl -s -m1 -o /dev/null -w "%{http_code}\n" http://10.0.0.100:8000/health'

# B. 停掉写者节点的 keepalived：VIP 漂走，写者不变（分叉场景，见 §11）
ssh 10.0.0.11 "systemctl stop keepalived"

# C. 观察轮转
kubectl -n $NS logs -f -l app=queqiao-router | grep -E "rotation|promoted"
```

### 8.3 排障

| 现象 | 原因 | 处理 |
| :--- | :--- | :--- |
| 三台都 `standby` + `reason=lock_held` | 某台进程占着锁但没被探到（VIP 不在它那） | 找到 `attached` 的节点；若不响应，重启该 Pod |
| `state=broken` | 轮转后没接回新库 | 看 `last_error`；**重启该 Pod**（它可能还占着新库锁） |
| `state=rotating` 持续数分钟 | 卡在 checkpoint / NFS | 看 `for_seconds`、`record_YYYYMM.db`；必要时重启 |
| 三台都 `standby` + `reason=init_failed` | 库损坏 / schema 过新 / 权限 | 不会自愈，修库或换镜像 |
| VIP 反复漂移 | 权重差 ≤ 基础优先级差 / 节点上探针抖动 | 检查 `weight 60`、`fall/rise` |
| 审计接口 503 | 打到 standby 节点 | 只通过 VIP 访问 |
| 日志 `passthrough mode` | 配置缺 `check_config:` | 补全后重启 |

---

## 9. 告警

| 条件 | 级别 | 处置 |
| :--- | :--- | :--- |
| `state=broken` | P1 | 重启 Pod |
| `state=rotating` 且 `for_seconds > 180` | P1 | 轮转卡住 |
| `state=standby` 且 `reason=init_failed` | P1 | 不自愈 |
| `state=standby` 且 `reason=lock_held` 且**本节点是 VIP 持有者** | P1 | VIP 与写者错位 |
| 没有任何节点持有 VIP | P1 | keepalived 全挂 / 网络分区 |
| `db_gate_rejected` / `db_gate_waiting` 持续 >0 | P2 | 存储饱和 |
| `db_write_dropped` 增长 | P2 | 审计在丢 |

一个可直接用的巡检脚本（cron / systemd timer 每 30s，异常退出非 0）：

```sh
#!/bin/sh
# /usr/local/bin/qq-ha-check.sh
VIP=10.0.0.10
NODES="10.0.0.11 10.0.0.12 10.0.0.13"
rc=0; holder=""

for n in $NODES; do
  ssh -o ConnectTimeout=2 "$n" "ip -o addr show dev eth0 | grep -q 'inet $VIP/'" 2>/dev/null \
    && holder="$n"
done
[ -z "$holder" ] && { echo "CRITICAL: no node holds VIP $VIP"; rc=2; }

for n in $NODES; do
  body=$(curl -sS -m 3 "http://$n:8000/health" 2>/dev/null) \
    || { echo "CRITICAL: $n /health unreachable"; rc=2; continue; }
  state=$(printf '%s' "$body" | sed -n 's/.*"state":"\([a-z]*\)".*/\1/p')
  reason=$(printf '%s' "$body" | sed -n 's/.*"reason":"\([a-z_]*\)".*/\1/p')
  for_seconds=$(printf '%s' "$body" | sed -n 's/.*"for_seconds":\([0-9]*\).*/\1/p')
  case "$state" in
    attached) ;;
    rotating)
      [ -n "$for_seconds" ] && [ "$for_seconds" -gt 180 ] \
        && { echo "CRITICAL: $n rotating for ${for_seconds}s"; rc=2; } ;;
    broken) echo "CRITICAL: $n audit broken"; rc=2 ;;
    standby)
      if [ "$reason" = "lock_held" ]; then
        [ "$n" = "$holder" ] && { echo "CRITICAL: VIP holder $n is standby"; rc=2; }
      else
        echo "CRITICAL: $n standby reason=$reason"; rc=2
      fi ;;
    *) echo "CRITICAL: $n unknown state='$state'"; rc=2 ;;
  esac
done
exit $rc
```

---

## 10. 与冷备方案的取舍

- **要最短切换、又不想让切换依赖控制面** → 本文（常驻）。
- **资源紧张、或希望 standby 完全不起容器** → [冷备](./HIGH_AVAILABILITY.md)。
- 常驻方案的额外成本：每台多一个空转的 Rust 进程 + 每 2s 一次只读探测（几 KB 元数据），可忽略。

---

## 11. 已知边界

1. **单写者**：吞吐上限由写者 + 共享存储决定，加副本不提升吞吐。
2. **切换会断在途流**：SSE 长连接在 Pod 停止时中断，客户端需重试。
3. **`broken` 不会自愈**：需要重启 Pod（它可能还占着新库的锁，别的节点等不到）。
4. **`rotating` 卡死没有应用侧上界**：目前只能靠 `for_seconds` 告警；若轮转在 NFS 上永久卡住，
   VIP 会留在不写审计的节点上。需要的话可以给 `rotating` 加宽限时间（超时改报 `broken`）。
5. **keepalived 在写者节点挂掉**：VIP 漂走但锁还在原节点，是唯一会分叉的场景；
   systemd `Restart=always` + 上面的巡检脚本兜底。
6. **网络分区**：两边可能各有一个 VRRP master；**锁仍然唯一**，不会双写，但没有锁的那边会丢审计。
7. **`hostNetwork`**：`:8000` 直接暴露在节点网卡，不受 NetworkPolicy 约束，需要防火墙收敛。
8. **镜像必须预拉**：切换时不拉镜像，否则多几十秒。

---

## 附：环境变量

| 变量 | 建议 | 说明 |
| :--- | :--- | :--- |
| `AUDIT_DB_STANDBY` | `1` | 抢不到锁时降级起服并后台重试 |
| `AUDIT_DB_RETRY_SEC` | `2` | standby 重试间隔，决定接管速度 |
| `SHUTDOWN_DEADLINE_SECS` | `8` | SIGTERM 后强制退出时限；`0` 关闭 |
| `DB_MAX_INFLIGHT` | `32` | 审计库同时在飞操作上限 |
| `DB_GATE_TIMEOUT_MS` | `1000` | 等闸门许可的超时，超时快速失败 |
| `AUDIT_QUEUE_CAPACITY` | `10000` | 审计写队列容量 |
| `AUDIT_ENQUEUE_TIMEOUT_MS` | `5000` | 队列满时单条等待上限（在 spawn 的任务里，不阻塞响应） |
| `RECD_PATH` | **不设** | 默认 `sqlite:./logs/record.db` |
| `TZ` | `Asia/Shanghai` | 日志分文件与轮转时刻 |
