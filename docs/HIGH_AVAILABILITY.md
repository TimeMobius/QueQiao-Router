# 高可用部署：keepalived 起停 + Kubernetes Pod

沿用之前确定的模型——**keepalived 决定谁持有 VIP，notify 脚本负责起停「服务」**。
在裸机上「服务」是 systemd 单元；在 k8s 里「服务」就是这个节点上的那个 Pod。

> 另一种形态是**三副本常驻 + VIP 跟随审计库写者**（切换 2~4s，不依赖 kubectl/API Server），
> 见 [《高可用部署（三副本常驻）》](./HIGH_AVAILABILITY_ALWAYS_ON.md)。

本文只讲实施：三个 Deployment（一节点一个）默认 0 副本，MASTER 节点的 notify 把它拉到 1，
BACKUP 节点拉回 0。备用机是**冷备**——没有 Pod 常驻，不存在「两台同时写审计」，
也不存在「谁写审计 / 谁接流量」错位。

---

## 1. 结构

```
                       ┌────────── VIP 10.0.0.100 ──────────┐
                       │        keepalived（三台节点）        │
                       ▼                                    ▼
                 node-1（MASTER）                     node-2 / node-3（BACKUP）
                       │                                    │
        notify_master: scale qq-gw-01 → 1          notify_backup: scale → 0
                       │                                    │
                 pod qq-gw-01-xxxx                  （没有 Pod）
                 hostNetwork :8000
                 持有 record.db 独占锁
```

| 角色 | Pod | 谁决定 |
| :--- | :--- | :--- |
| MASTER | 恰好 1 个（在 VIP 所在节点） | keepalived notify → `kubectl scale --replicas=1` |
| BACKUP | 0 个 | keepalived notify → `--replicas=0` |

为什么不是「三台常驻 + readiness 门控」：那样等于回到「三台都跑」，待命的两台会一直丢弃审计，
且一旦 readiness 用错（比如挂在会被鉴权插件改写的 `/health` 上）发布就会卡死。
这里保持和裸机一致的**冷备**语义，最不容易出错。

---

## 2. 前置条件

### 2.1 镜像：鉴权版 `-c`

- 标签形如 `queqiao-router:b790-c`（`-c` = 含鉴权插件）；
- **必须 ≥ b777**（standby 模式从该版本开始），当前建议直接用最新 `-c` 版本；
- **三台节点都预拉镜像**（`ctr -n k8s.io images import ...` 或推到私有 registry 后先 `docker pull`）。
  冷备切换要现场起 Pod，没预拉就是几十秒的镜像拉取。

### 2.2 配置文件

鉴权版里网关与鉴权插件**读同一个文件** `./config/config.yaml`，插件依赖其中的 `check_config:` 段。
缺这一段时插件会**静默退回 passthrough（鉴权失效）**，启动日志打印：

```
[check_api_auth] passthrough mode
```

看到这行就说明鉴权没生效，改完配置再确认它消失。

### 2.3 共享存储

沿用现有映射：一个共享目录，下面有 `config/` 和 `logs/`。

| 项 | 要求 |
| :--- | :--- |
| 协议 | NFSv4.1+（`hard`，**不要 `nolock`**）；iSCSI 块设备更稳 |
| 访问模式 | `ReadWriteMany`（三个节点都要挂，虽然同一时刻只有一个 Pod 在写） |
| 权限 | Pod 的 uid/gid 与导出允许写入的一致；`root_squash` 时见 §3.2 注释 |
| 目录 | 必须是已有目录（`subPath` 不会自动创建） |

> **不设置 `RECD_PATH`**：镜像默认 `sqlite:./logs/record.db`，把共享盘挂到 `/app/logs`
> 就落到共享路径，和现有部署一致。
> **不要把 `logs/` 挂成 emptyDir**，否则每次重建 Pod 都丢审计库。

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
    path: /export/queqiao            # 下有 config/ 与 logs/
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

### 3.2 每节点一个 Deployment

下面是 node-1 的；另外两台**复制一份**，只改 `metadata.name`、`nodeSelector`、label 里的编号。

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: qq-gw-01                    # node-2 / node-3 改成 qq-gw-02 / qq-gw-03
  namespace: queqiao
spec:
  replicas: 0                       # 默认不起；只由 keepalived notify 拉起
  # hostNetwork 下不能有 surge 副本（同一个 :8000 会冲突），必须 Recreate
  strategy:
    type: Recreate
  selector:
    matchLabels:
      app: qq-gw
      node: "01"
  template:
    metadata:
      labels:
        app: qq-gw
        node: "01"
    spec:
      # 固定落在本节点：VIP 漂到哪台，就由哪台的 Deployment 出 Pod
      nodeSelector:
        kubernetes.io/hostname: node-1
      # 直接用节点网络：VIP 流量一跳到达，不经过 CNI / Service
      hostNetwork: true
      dnsPolicy: ClusterFirstWithHostNet
      terminationGracePeriodSeconds: 30
      containers:
        - name: gateway
          image: registry.local/queqiao-router:b790-c
          imagePullPolicy: IfNotPresent
          workingDir: /app
          ports:
            - name: http
              containerPort: 8000
          env:
            # 抢不到库锁时不崩溃，以 standby 起服并后台重试（交接重叠窗口用）
            - name: AUDIT_DB_STANDBY
              value: "1"
            - name: AUDIT_DB_RETRY_SEC
              value: "2"
            # SIGTERM 后强制退出时限（默认 8s），要小于 terminationGracePeriodSeconds
            - name: SHUTDOWN_DEADLINE_SECS
              value: "8"
            - name: TZ
              value: "Asia/Shanghai"
            # 不设 RECD_PATH：默认 sqlite:./logs/record.db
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
          # 用 TCP 而不是 /health：鉴权插件会在上游降级时把 /health 改成 503
          livenessProbe:
            tcpSocket:
              port: http
            periodSeconds: 10
            failureThreshold: 6
          # 没有 Service，不需要 readinessProbe；要接监控再加 httpGet /health
          # securityContext:            # NFS 开了 root_squash 时取消注释
          #   runAsUser: 1000
          #   runAsGroup: 1000
      volumes:
        - name: shared
          persistentVolumeClaim:
            claimName: queqiao-shared
```

> 三个 Deployment 各自独立，互不影响：keepalived 只动本节点那一个。

---

## 4. keepalived

### 4.1 `/etc/keepalived/keepalived.conf`（node-1）

```conf
global_defs {
    router_id qq-gw-01              # 每台不同
    script_user root
    enable_script_security
}

vrrp_instance VI_GW {
    state BACKUP                    # 三台都写 BACKUP（nopreempt 的前提）
    nopreempt                       # 故障恢复后不抢回 VIP，避免再来一次起停
    interface eth0
    virtual_router_id 51
    priority 150                    # 150 / 140 / 130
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

    notify_master "/usr/local/bin/gw-role.sh"
    notify_backup "/usr/local/bin/gw-role.sh"
    notify_fault  "/usr/local/bin/gw-role.sh"
    notify_stop   "/usr/local/bin/gw-role.sh"
}
```

**没有 `vrrp_script`**，这是刻意的：

- 冷备节点上根本没有 Pod，任何「探本机服务」的检查在备机上必然失败。
  若给它扣权重，主节点故障时备机权重也被扣，VIP 反而留在已经没 Pod 的节点上；
  若只在「持有 VIP 时」才检查，又会在切换后出现「旧节点一松手就恢复健康、把 VIP 抢回来」的抖动。
- Pod 自己崩了由 ReplicaSet 在本节点重建（2~5s），不需要漂 VIP；节点整体故障由 VRRP 超时处理。

如果确实需要「Pod 起不来时也把 VIP 让出去」，见 §8 的可选看门狗。

### 4.2 `/etc/queqiao/gw.env`（每台不同）

```sh
NS=queqiao
GW_DEPLOY=qq-gw-01                  # node-2/3 改成各自的 Deployment 名
VIP=10.0.0.10
IFACE=eth0
export KUBECONFIG=/etc/queqiao/kubeconfig
```

### 4.3 `/usr/local/bin/gw-role.sh`（chmod 755，root）

```sh
#!/bin/sh
# keepalived notify：$1=INSTANCE|GROUP  $2=名字  $3=MASTER|BACKUP|FAULT|STOP
set -u
. /etc/queqiao/gw.env

STATE="${3:-${1:-}}"
case "$STATE" in
  MASTER) REPLICAS=1 ;;            # 成为 MASTER：拉起本节点 Pod
  *)      REPLICAS=0 ;;            # 其他状态：停掉本节点 Pod
esac

{
  echo "$(date '+%F %T') state=$STATE replicas=$REPLICAS"
  kubectl -n "$NS" scale "deploy/$GW_DEPLOY" --replicas="$REPLICAS" --wait=false
} >>/var/log/queqiao-role.log 2>&1
exit 0
```

- `--wait=false`：立即返回，keepalived 不会因为等 Pod 而耽误状态机。
- 脚本幂等：重复 MASTER / 重复 BACKUP 都不会出问题。

### 4.4 启动前先把本节点归零

节点重启后，Deployment 的 `spec.replicas` 还停在**上次的值**（可能正好是 1），
kubelet 会先把 Pod 拉起来，这时 keepalived 可能已经把 VIP 判给了别的节点——
于是出现「A 有锁没流量、B 有流量在丢审计」。用一个启动前钩子消掉这个窗口：

`/usr/local/bin/gw-init.sh`（chmod 755）：

```sh
#!/bin/sh
set -u
. /etc/queqiao/gw.env

# 开机场景：本机还没有 VIP，必须先把可能残留的 Pod 归零，交给选举决定谁来跑。
# 重启 keepalived 场景：本机仍持有 VIP（说明还是 MASTER），不能把自己的 Pod 杀掉。
if ip -o addr show dev "$IFACE" 2>/dev/null | grep -q "inet $VIP/"; then
  exit 0
fi

kubectl -n "$NS" scale "deploy/$GW_DEPLOY" --replicas=0 --wait=false \
  >>/var/log/queqiao-role.log 2>&1 || true
```

```ini
# /etc/systemd/system/keepalived.service.d/10-queqiao.conf
[Service]
ExecStartPre=-/usr/local/bin/gw-init.sh
```

```bash
systemctl daemon-reload
```

顺序因此是：**本节点 Deployment 归零 → keepalived 启动 → 选举 → 赢家 notify_master 拉起到 1**。
`gw-init.sh` 只动本节点的 Deployment，三台同时开机也不会互相踩；
脚本里那个「本机已有 VIP 就跳过」的判断，是为了让 `systemctl restart keepalived`
不会误杀正在服务的 master Pod（此时只是短暂停止通告，Pod 继续持有库锁）。

### 4.5 权限

节点上的脚本需要能 `scale` 该命名空间的 Deployment。两种做法：

**做法一（最省事）**：用节点上的管理 kubeconfig

```bash
install -m 600 /etc/kubernetes/admin.conf /etc/queqiao/kubeconfig
```

**做法二（最小权限）**：

```yaml
apiVersion: v1
kind: ServiceAccount
metadata: { name: gw-scaler, namespace: queqiao }
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata: { name: gw-scaler, namespace: queqiao }
rules:
  - apiGroups: ["apps"]
    resources: ["deployments", "deployments/scale"]
    verbs: ["get", "list", "watch", "patch", "update"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata: { name: gw-scaler, namespace: queqiao }
subjects:
  - kind: ServiceAccount
    name: gw-scaler
    namespace: queqiao
roleRef:
  kind: Role
  name: gw-scaler
  apiGroup: rbac.authorization.k8s.io
```

```bash
NS=queqiao
TOKEN=$(kubectl -n $NS create token gw-scaler --duration=8760h)
CA=$(kubectl config view --raw -o jsonpath='{.clusters[0].cluster.certificate-authority-data}')
SERVER=$(kubectl config view --raw -o jsonpath='{.clusters[0].cluster.server}')
mkdir -p /etc/queqiao
cat >/etc/queqiao/kubeconfig <<EOF
apiVersion: v1
kind: Config
clusters:
- name: k8s
  cluster: { server: "$SERVER", certificate-authority-data: "$CA" }
users:
- name: gw-scaler
  user: { token: "$TOKEN" }
contexts:
- name: gw
  context: { cluster: k8s, user: gw-scaler }
current-context: gw
EOF
chmod 600 /etc/queqiao/kubeconfig
```

> Token 到期前要轮换（把 `create token` 写进定期任务）；节点上还需要 `kubectl` 可执行文件。

---

## 5. 时序

### 正常启动

```
三台 keepalived 启动 → 各自 gw-init.sh 把本节点 Deployment 归零
                    → 选举 MASTER（优先级 150/140/130）
MASTER  → notify_master → scale qq-gw-01 = 1 → Pod 调度（nodeSelector 精确命中）
        → 容器启动 → 拿 record.db 锁 → 监听 :8000          ≈ 2~4s
BACKUP  → notify_backup → scale = 0（本来就是 0，幂等）
```

### 节点故障（掉电 / 网络隔离）

```
t0      master 节点失联
t0+3s   VRRP 判定超时 → VIP 漂到 node-2
t0+3s   node-2 notify_master → scale qq-gw-02 = 1
t0+5~7s Pod 起来、拿到锁、监听 :8000 → 恢复
```

旧节点已死，锁由内核释放，不存在等待。

### 进程崩溃（pod 还活着）

```
kubelet 发现容器退出 → ReplicaSet 原地重建
   ≈ 2~5s 恢复；VIP 不动（同一节点）
若此时旧进程还在优雅退出，新 Pod 以 standby 起服，锁释放后 ≤2s 接管
```

### 手工维护切换

```
在 master 上 systemctl stop keepalived
  → notify_stop → scale 本节点 = 0 → Pod 收到 SIGTERM
  → 优雅关闭（flush 审计，最长 8s）→ 释放锁
  → VIP 早已漂到 node-2（notify_master → 起 Pod）
  → 若新 Pod 先到，会以 standby 等锁，锁一放就接管
```

---

## 6. 升级

三个 Deployment 是独立的，升级顺序天然可控：

```bash
NS=queqiao
NEW=registry.local/queqiao-router:b791-c

# 1) 先改两个 BACKUP 的（没有 Pod，改完不产生任何影响）
kubectl -n $NS set image deploy/qq-gw-02 gateway=$NEW
kubectl -n $NS set image deploy/qq-gw-03 gateway=$NEW

# 2) 再改 MASTER 的（Recreate：1 个 Pod 停 → 起，约 5~8s 中断）
kubectl -n $NS set image deploy/qq-gw-01 gateway=$NEW
kubectl -n $NS rollout status deploy/qq-gw-01
```

MASTER 那一步有 5~8 秒中断，原因：

- `strategy: Recreate` 是必须的——`hostNetwork` 下 surge 副本会和旧 Pod 抢 `:8000`；
- 想更平滑：先 `scale qq-gw-01=0`，等 keepalived 把 VIP 判给别台（此时别台 Pod 起好），
  再 `scale qq-gw-01=1` 并 `scale` 别台回去——即手工把「master」挪到另一台，再升级这一台。

---

## 7. 运维

### 7.1 验收

```bash
NS=queqiao

# 1) 只有一台有 Pod
kubectl -n $NS get pods -o wide            # 期望 1 个 Running

# 2) VIP 在那台上
for n in 10.0.0.11 10.0.0.12 10.0.0.13; do
  echo -n "$n: "; ssh "$n" "ip -o addr show | grep -c 10.0.0.100"
done

# 3) 通过 VIP 访问
curl -s http://10.0.0.100:8000/health
# {"status":"ok","config":"ok","audit":{"state":"attached","lock":"this_process",
#  "retry_seconds":5,"writer_attached":true},...}

# 4) 审计库在共享盘
POD=$(kubectl -n $NS get pod -o name | head -1)
kubectl -n $NS exec "$POD" -- sh -c 'ls -l /app/logs/record.db*'
```

### 7.2 演练

```bash
NS=queqiao
# A. 杀 Pod：应在同节点自愈，VIP 不动（--force 可模拟崩溃路径）
kubectl -n $NS delete pod -l app=qq-gw

# B. 切节点：停掉 master 的 keepalived
ssh 10.0.0.11 "systemctl stop keepalived"
# 期望 3~8s 内另一台出 Pod 并接管 VIP

# C. 观察重叠窗口（新 Pod 先 standby 后接管）
kubectl -n $NS logs -f -l app=qq-gw | grep -E "standby|promoted"
```

### 7.3 排障

| 现象 | 原因 | 处理 |
| :--- | :--- | :--- |
| 没有 Pod 在跑 | 该节点是 BACKUP（正常），或 notify 脚本失败 | 看 `/var/log/queqiao-role.log`；`kubectl -n queqiao get deploy` 看副本数 |
| 两台同时有 Pod | keepalived 抖动 / 手工 scale 过 | 文件锁保证只有一个写者；把非 VIP 节点的 Deployment 归零 |
| Pod 起不来（ImagePullBackOff） | 节点没预拉镜像 / 密码错误 | 预拉或修 registry；此时 VIP 不会漂，需人工介入 |
| 日志 `passthrough mode` | 配置缺 `check_config:` | 补全配置后重启 Pod |
| `audit.state` 长时间 `standby` + `reason:"lock_held"` | 旧 Pod 还没退干净 / NFS 卡住 | 看 `audit.for_seconds`、旧 Pod 状态与 `SHUTDOWN_DEADLINE_SECS`；必要时 `kubectl delete pod --force` |
| `audit.state` 长期 `standby` + `reason:"init_failed"` | 库损坏 / schema 比二进制新 / 权限不对，等锁不会好 | 看 `audit.last_error`；这是**不会自愈**的，要修库或换镜像 |
| `audit.state` = `rotating` | 月初的计划内轮转（`seal` → `rename` → 新库 → `resume`），正常只有秒级 | 看 `for_seconds` 与 `logs/` 下 `record_YYYYMM.db`；持续数分钟说明卡在 checkpoint 或 NFS |
| `audit.state` = `broken` | 轮转后没能接回新库（`writer_attached:false` 且不在轮转），审计只丢不写 | 看 `audit.last_error` 与 `logs/` 下 `record_*.db`；修好后重启 Pod 重新走轮转 |
| 审计接口 503 | 直连了 BACKUP 节点（那里其实没 Pod） | 只通过 VIP 访问 |
| 切换后 VIP 在但连不上 | 新 Pod 还在启动 | `kubectl get pods -w`；正常 2~4s |

---

## 8. 可选：Pod 起不来时自动让出 VIP

默认模型里，「节点活着但 Pod 起不来」不会触发漂移（VRRP 只看节点存活）。
需要自动化的话，加一个**只在 MASTER 上生效**的看门狗（注意必须配 `nopreempt`，否则会来回抢）：

```sh
#!/bin/sh
# /usr/local/bin/chk_gw.sh —— 仅当本节点持有 VIP 时，才要求本节点 Pod 在监听
ip -o addr show dev eth0 | grep -q '10\.0\.0\.10/' || exit 0
ss -ltn | grep -q ':8000 '
```

```conf
vrrp_script chk_gw {
    script   "/usr/local/bin/chk_gw.sh"
    interval 5
    timeout  3
    fall     6            # 连续 30s 起不来才让位
    rise     1
    weight   -60          # 扣到低于备机（150-60=90 < 140）
}
```

```conf
vrrp_instance VI_GW {
    track_script { chk_gw }
    ...
}
```

只要 `nopreempt` 在，旧节点让位后即使脚本恢复健康也不会把 VIP 抢回来；
代价是「VIP 在但服务不可用」的窗口变成 30s，且脚本逻辑不对会让 VIP 漂到没有 Pod 的节点上。
**没有明确需求时不建议开**。

---

## 9. 已知边界

1. **冷备**：切换一定包含「起 Pod」，比常驻热备多 2~4s。
2. **依赖 API Server**：notify 脚本要调 `kubectl scale`，控制面不可用时无法完成切换
   （比裸机 systemd 多一个依赖，这是用 Pod 承载服务的固有代价）。
3. **依赖镜像已预拉**：否则切换会叠加镜像拉取时间。
4. **`hostNetwork`**：`:8000` 直接暴露在节点网卡上，不受 NetworkPolicy 约束，需要防火墙收敛。
5. **切换会断在途流**：SSE 长连接在 Pod 停止时中断，客户端需重试。
6. **重叠窗口的审计**：旧 Pod 优雅退出期间新 Pod 处于 standby，这段记录会丢，计入 `db_write_dropped`。
7. **keepalived 自身崩溃**：Pod 会继续跑（它仍持有锁），但 VIP 会漂走 →
   出现「有锁没流量」。用 systemd `Restart=always` 收敛，并加监控告警「Pod 在跑但本节点没有 VIP」。

---

## 附：涉及的环境变量与参数

| 名称 | 值 | 说明 |
| :--- | :--- | :--- |
| `AUDIT_DB_STANDBY` | `1` | 抢不到库锁时不崩溃，降级起服并重试（≥ b777） |
| `AUDIT_DB_RETRY_SEC` | `2` | standby 重试间隔，决定重叠窗口的接管速度 |
| `SHUTDOWN_DEADLINE_SECS` | `8` | SIGTERM 后强制退出时限，`0` 关闭 |
| `RECD_PATH` | **不设** | 默认 `sqlite:./logs/record.db`，落在共享 `logs/` |
| `TZ` | `Asia/Shanghai` | 日志分文件与轮转时刻 |
| `strategy` | `Recreate` | `hostNetwork` 下不能 surge |
| `terminationGracePeriodSeconds` | `30` | 大于 `SHUTDOWN_DEADLINE_SECS` |
| 探针 | `tcpSocket: 8000` | 不要用 `/health`：鉴权插件会把它改成 503 |
