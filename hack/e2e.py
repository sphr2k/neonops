#!/usr/bin/env python3
"""Release gate on disposable kind clusters: create, access, ordinary restart, shared instances,
users, branch, point in time, dump, deletion, move, major upgrade, total loss.

RustFS runs outside Kubernetes and is all that survives the loss. The pageserver
volume is a 1 GiB filesystem, smaller than the database."""
import base64, json, os, re, subprocess, sys, tempfile, threading, time, traceback
from datetime import datetime

NAME, S3, NET = "neonops-e2e", "neonops-e2e-s3", "kind"
PEAT = "ghcr.io/zabaca/peat/{}:release-2026-12-26"
STORAGE, COMPUTE, OPERATOR = PEAT.format("storage"), {v: PEAT.format(f"compute-pg{v}") for v in (18, 19)}, os.environ.get("IMAGE", "ko.local/neonops:dev")
TMP = tempfile.mkdtemp(prefix="neonops-e2e-")
ENV = {**os.environ, "KUBECONFIG": f"{TMP}/kubeconfig"}
T0 = time.time()


def log(*a): print(f"[{time.time() - T0:6.0f}s]", *a, flush=True)


def sh(*a, stdin=None, check=True):
    r = subprocess.run(a, env=ENV, text=True, capture_output=True, input=stdin, timeout=600)
    if check and r.returncode: raise RuntimeError(f"{' '.join(a)[:200]}\n{r.stdout[-500:]}{r.stderr[-1500:]}")
    return r.stdout.strip()


def k(*a, **kw): return sh("kubectl", "-n", "apps", *a, **kw)
def apply(*objs): k("apply", "-f", "-", stdin=json.dumps({"apiVersion": "v1", "kind": "List", "items": objs}))
def get(kind, name): return json.loads(k("get", kind, name, "-o", "json"))


def ready(kind, name):
    o = get(kind, name)
    c = next((c for c in o.get("status", {}).get("conditions", []) if c["type"] == "Ready"), {})
    return c.get("status") == "True" and c.get("observedGeneration") == o["metadata"]["generation"], c.get("reason"), c.get("message")


def status(kind, name): return get(kind, name)["status"]
def condition(kind, name, want): return next((c["status"] for c in status(kind, name)["conditions"] if c["type"] == want), None)


def wait(what, f, secs=300):
    end, last = time.time() + secs, None
    while time.time() < end:
        try:
            last = f()
            if last is True or isinstance(last, tuple) and last[0] is True: return
        except RuntimeError as e: last = str(e)[-300:]
        time.sleep(2)
    raise TimeoutError(f"{what}: {last}")


def reason(kind, name, want): wait(f"{name} {want}", lambda: (ready(kind, name)[1] == want, *ready(kind, name)), 180)


BRANCHES = ("copy", "leaf", "past", "older")  # They keep the PostgreSQL name of inventory.


PASSWORDS = {}  # Of owners, where they were changed.
READER, WRITER = ({"name": n, "access": a, "passwordSecretRef": n} for n, a in (("reader", "ReadOnly"), ("writer", "ReadWrite")))


def password(db): return PASSWORDS.get(db, "s3cret-" + db)


def owner(db): return "app" if db in ("inventory", *BRANCHES) else "shop" if db == "before" else db
def instance(db): return status("neondatabase", db)["instance"]
def compute(db): return instance(db) + "-compute"
def pod_uid(db): return get("pod", compute(db))["metadata"]["uid"]


def psql_cmd(db, user=None, pw=None, host=None, name=None):
    return ["kubectl", "-n", "apps", "exec", "-i", compute(host or db), "--", "env", "PGPASSWORD=" + (pw or password(db)), "psql", "-h", host or db, "-U", user or owner(db),
            "-d", name or ("inventory" if db in BRANCHES else "shop" if db == "before" else db), "-qAtX", "-v", "ON_ERROR_STOP=1"]


def sql(db, q): return sh(*psql_cmd(db), "-c", q)


def as_user(db, user, q):
    """Logs in with what the operator published."""
    c = {f: base64.b64decode(v).decode() for f, v in get("secret", f"{db}-connection-{user}")["data"].items()}
    assert c["host"] == f"{db}.apps.svc" and c["username"] == user, c
    return sh(*psql_cmd(db, user, c["password"]), "-c", q)


def refused(why, f, *a, **kw):
    try: f(*a, **kw)
    except RuntimeError as e: assert why in str(e), e
    else: raise AssertionError(f"{a} was accepted")


def login(db, user, pw, **kw): return sh(*psql_cmd(db, user, pw, **kw), "-c", "select 1")


def neighbours_apart(a, b):
    """Two databases in one instance. Neither the owner nor a user gets from one to the other."""
    assert instance(a) == instance(b), (instance(a), instance(b))
    for x, y in ((a, b), (b, a)):
        assert login(x, None, None) == "1"; refused("permission denied for database", login, x, None, None, host=y, name=y)


class Client(threading.Thread):
    """Writes to a database through its Service, like an application that reconnects."""
    def __init__(self, db): super().__init__(daemon=True); self.db, self.acked, self.times, self.on = db, [], [], True; self.start()
    def run(self):
        cmd = ["kubectl", "-n", "apps", "exec", compute("inventory"), "--", "env", "PGPASSWORD=" + password(self.db), "PGCONNECT_TIMEOUT=2", "psql", "-h", self.db, "-U", owner(self.db), "-d", self.db, "-qAtX", "-v", "ON_ERROR_STOP=1", "-c", "insert into ticks default values returning id"]
        while self.on:
            r = subprocess.run(cmd, env=ENV, text=True, capture_output=True)
            if r.returncode == 0: self.acked.append(int(r.stdout)); self.times.append(time.time())
            time.sleep(0.2)
    def stop(self):
        """Returns the longest time without a commit. Every acknowledged one must be there."""
        self.on = False; self.join(); have = {int(i) for i in sql(self.db, "select id from ticks").split()}
        assert set(self.acked) <= have, f"lost {sorted(set(self.acked) - have)}"
        return max(b - a for a, b in zip(self.times, self.times[1:]))


def registry(): return json.loads(s3("http://127.0.0.1:19000/databases/home/control/v1/state.json"))
def moving(db, state): return (lambda m: (m.get("state") == state, m))(registry()["databases"][db].get("move") or {})


def users_ready(db, want="True"):
    o = get("neondatabase", db); c = next((c for c in o["status"]["conditions"] if c["type"] == "UsersReady"), {})
    return c.get("status") == want and c["observedGeneration"] == o["metadata"]["generation"], o["status"]


def lsn(s): a, b = s.split("/"); return (int(a, 16) << 32) + int(b, 16)
def secret(name, **data): return {"apiVersion": "v1", "kind": "Secret", "metadata": {"name": name}, "stringData": data}


def cluster(bootstrap):
    return {"apiVersion": "neonops.sphr2k.io/v1alpha1", "kind": "NeonCluster", "metadata": {"name": "home"}, "spec": {
        "clusterID": "home-e2e", "storage": {**location("home/")}, "bootstrap": bootstrap,
        "volumes": {"pageserver": {"size": "1Gi", "storageClassName": "small"}, "safekeeper": {"size": "5Gi"}}}}


def location(prefix): return {"endpoint": f"http://{s3_ip}:9000", "region": "auto", "bucket": "databases", "prefix": prefix, "credentialsSecretRef": "s3"}


def database(name, **spec):
    return {"apiVersion": "neonops.sphr2k.io/v1alpha1", "kind": "NeonDatabase", "metadata": {"name": name},
            "spec": {"clusterRef": "home", "databaseID": name, "postgresVersion": 18 if name == "orders" else 19, "authSecretRef": f"{name}-auth", **spec}}


def adopted(name, limit="600Mi"):
    return {"apiVersion": "neonops.sphr2k.io/v1alpha1", "kind": "NeonInstance", "metadata": {"name": name}, "spec": {"clusterRef": "home", "postgresVersion": 19, "provisioning": "Manual", "memory": {"request": "128Mi", "limit": limit}}}


SECRETS = lambda: [secret("s3", accessKeyID="e2e", secretAccessKey="e2e-password"), *(secret(f"{d}-auth", username=owner(d), password=password(d)) for d in ("inventory", "orders", "restored", "notes", "own", "brief", "shop", "before", *BRANCHES)), secret("reader", password="reader-2"), secret("writer", password="writer-1"), secret("buyer", password="buyer-1")]
CREATE = {"mode": "Create", "requestID": "initial-01"}


def kubernetes():
    # Cilium, because kindnet drops replies to Pods under a NetworkPolicy on kernels without NETFILTER_NETLINK_GLUE_CT.
    sh("kind", "create", "cluster", "--name", NAME, "--config", "-",
       stdin=json.dumps({"kind": "Cluster", "apiVersion": "kind.x-k8s.io/v1alpha4", "networking": {"disableDefaultCNI": True}}))
    sh("cilium", "install", "--version", "1.20.2", "--set", "operator.replicas=1")
    sh("cilium", "status", "--wait", "--wait-duration", "5m")
    node = f"{NAME}-control-plane"
    sh("docker", "exec", node, "sh", "-c", "truncate -s 1G /cache.img && mkfs.ext4 -q /cache.img && mkdir -p /mnt/cache && mount -o loop /cache.img /mnt/cache && chmod 777 /mnt/cache")
    for i in (STORAGE, *COMPUTE.values(), OPERATOR): sh("kind", "load", "docker-image", "--name", NAME, i)
    sh("kubectl", "create", "namespace", "apps")
    apply({"apiVersion": "storage.k8s.io/v1", "kind": "StorageClass", "metadata": {"name": "small"}, "provisioner": "kubernetes.io/no-provisioner"},
          {"apiVersion": "v1", "kind": "PersistentVolume", "metadata": {"name": "small"}, "spec": {"capacity": {"storage": "1Gi"}, "accessModes": ["ReadWriteOnce"],
           "storageClassName": "small", "hostPath": {"path": "/mnt/cache"}, "persistentVolumeReclaimPolicy": "Retain"}})
    sh("kubectl", "apply", "-k", "config")
    sh("kubectl", "-n", "neonops-system", "patch", "deploy", "neonops", "--type=json", "-p", json.dumps([{"op": "add", "path": "/spec/template/spec/containers/0/args",
       "value": [f"--storage-image={STORAGE}", *(f"--compute-image={v}={i}" for v, i in COMPUTE.items()), f"--operator-image={OPERATOR}"]}, {"op": "replace", "path": "/spec/template/spec/containers/0/image", "value": OPERATOR},
       {"op": "replace", "path": "/spec/template/spec/containers/0/imagePullPolicy", "value": "IfNotPresent"}]))
    sh("kubectl", "-n", "neonops-system", "rollout", "status", "deploy/neonops", "--timeout=120s")
    log("Kubernetes and operator are up")


def cleanup():
    sh("kind", "delete", "cluster", "--name", NAME, check=False)
    sh("docker", "rm", "-fv", S3, check=False)


def markers_of(db): return sql(db, "select v from marker order by v").split()
def objects(prefix): return s3(f"http://127.0.0.1:19000/databases?list-type=2&prefix={prefix.replace('/', '%2F')}").count("<Key>")


def segments(name):
    """The full WAL segments in the archive of an instance's current timeline."""
    i = registry()["instances"][name]; prefix = f"home/safekeeper/{i['tenantID']}/{i['timelineID']}/"
    return set(re.findall(f"<Key>{prefix}([0-9A-F]{{24}})</Key>", s3(f"http://127.0.0.1:19000/databases?list-type=2&prefix={prefix.replace('/', '%2F')}")))


def outside(*a):
    """Runs in a Pod that is no component of the cluster."""
    r = subprocess.run(["kubectl", "-n", "apps", "exec", "outsider", "--", *a], env=ENV, text=True, capture_output=True, timeout=60)
    return (r.stdout + r.stderr).strip()


def http(url, *a): return outside("curl", "-s", "-m", "5", "-o", "/dev/null", "-w", "%{http_code}", *a, url)[:3]


def s3(*a): return sh("curl", "-sS", "--aws-sigv4", "aws:amz:auto:s3", "-u", "e2e:e2e-password", *a)


def diagnose():
    for a in (["get", "neoncluster,neoninstance,neondatabase,pod,pvc", "-o", "wide"], ["describe", "neoncluster,neoninstance,neondatabase"], *(["logs", p, "--tail=25"] for p in ("home-pageserver", "home-safekeeper")), ["logs", "-l", "neonops.sphr2k.io/component=compute", "--prefix", "--tail=15"]):
        print(k(*a, check=False)[-5000:], flush=True)
    print(sh("kubectl", "-n", "neonops-system", "logs", "deploy/neonops", "--tail=60", check=False)[-8000:])


cleanup()
try:
    kubernetes()
    sh("docker", "run", "-d", "--name", S3, "--network", NET, "--user", "root", "-p", "127.0.0.1:19000:9000", "-e", "RUSTFS_VOLUMES=/data", "-e", "RUSTFS_ADDRESS=0.0.0.0:9000",
       "-e", "RUSTFS_ACCESS_KEY=e2e", "-e", "RUSTFS_SECRET_KEY=e2e-password", "-v", "/data", "rustfs/rustfs:1.1.0")
    s3_ip = sh("docker", "inspect", S3, "--format", "{{.NetworkSettings.Networks.kind.IPAddress}}")
    wait("bucket", lambda: "200" in s3("-X", "PUT", "-o", "/dev/null", "-w", "%{http_code}", "http://127.0.0.1:19000/databases"))

    log("GATE 1: create, resources in reverse order")
    apply(database("inventory"), database("orders")); time.sleep(5); apply(cluster(CREATE)); time.sleep(5); apply(*SECRETS())
    for d in ("inventory", "orders"): wait(d, lambda: ready("neondatabase", d))
    ids = {d: get("neondatabase", d)["status"]["timelineID"] for d in ("inventory", "orders")}
    tenants = {d: get("neondatabase", d)["status"]["tenantID"] for d in ids}
    for d in ids: sql(d, f"create table marker(v text); insert into marker values('{d}-1')")
    apply(*SECRETS(), cluster(CREATE), database("inventory"), database("orders"))
    assert status("neondatabase", "orders")["connection"] == {"host": "orders.apps.svc", "port": 5432, "database": "orders", "secretName": "orders-connection"}
    wait("recoverableTime", lambda: ("recoverableTime" in status("neondatabase", "orders")["recovery"] and condition("neondatabase", "orders", "ContinuousArchiving") == "True", status("neondatabase", "orders")))
    st = status("neoncluster", "home"); assert st["phase"] == "Ready" and [c["ready"] for c in st["components"]] == [True] * 3 and condition("neoncluster", "home", "ObjectStorageReachable") == "True", st
    log("  ok", ids)

    log("Access without a token")
    apply({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "outsider"}, "spec": {"containers": [{"name": "c", "image": STORAGE, "command": ["sleep", "infinity"]}]}})
    k("wait", "pod/outsider", "--for=condition=Ready", "--timeout=60s")
    ip = get("pod", compute("inventory"))["status"]["podIP"]
    got = {u: http(f"http://{u}") for u in ("home-pageserver:9898/metrics", "home-safekeeper:7676/metrics", f"{ip}:3080/metrics", "home-pageserver:9898/v1/tenant", "home-safekeeper:7676/v1/tenant/timeline",
                                          f"{ip}:3080/status", f"{ip}:3081/status", "home-broker:50051/", "home-pageserver:6400/", "home-safekeeper:5454/")}
    log(" ", got); assert list(got.values()) == ["200"] * 3 + ["401"] * 2 + [got[f"{ip}:3080/status"]] + ["000"] * 4 and got[f"{ip}:3080/status"][0] == "4"
    url = f"home-pageserver:9898/v1/tenant/{tenants['inventory']}"; assert http(url, "-X", "DELETE") == "401" and http(url, "-X", "DELETE", "-H", "Authorization: Bearer x.y.z")[0] == "4"
    # A compute may reach the data ports, but not without its token.
    for host, port in (("home-pageserver", 6400), ("home-safekeeper", 5454)):
        out = subprocess.run(["kubectl", "-n", "apps", "exec", compute("inventory"), "--", "psql", "-w", f"host={host} port={port} user=x dbname=x", "-c", "show x"], env=ENV, text=True, capture_output=True, timeout=60).stderr
        assert "password" in out, (host, out)
    log("  ok, only status and metrics answer")

    log("GATE 2: ordinary restarts")
    claims = k("get", "pvc", "-o", "jsonpath={.items[*].metadata.uid}")
    for p in (compute("inventory"), "home-safekeeper", "home-pageserver"):
        k("delete", "pod", p); time.sleep(3)
        for o in (("neoncluster", "home"), ("neondatabase", "inventory"), ("neondatabase", "orders")): wait(f"{o} after {p}", lambda: ready(*o))
        for d in ids: assert sql(d, "select v from marker") == f"{d}-1", (p, d)
        log("  ok after deleting", p)
    assert claims == k("get", "pvc", "-o", "jsonpath={.items[*].metadata.uid}")
    assert ids == {d: get("neondatabase", d)["status"]["timelineID"] for d in ids} and get("neoncluster", "home")["status"]["epoch"] == 1

    log("Crash of a PostgreSQL process")
    for d in ids:
        starts = lambda: get("pod", compute(d))["status"]["containerStatuses"][0]["restartCount"]
        before = starts(); sql(d, "create table crash as select generate_series(1, 100000) i")
        k("exec", compute(d), "--", "sh", "-c", "kill -SEGV $(grep -la 'WAL propose[r]' /proc/[0-9]*/cmdline | cut -d/ -f3)")
        wait(f"new container of {d}", lambda: starts() == before + 1, 60); wait(d, lambda: ready("neondatabase", d)); wait(d, lambda: sql(d, "select count(*) from crash") == "100000", 60); sql(d, "drop table crash")
    log("  ok, it came back with its data")

    log("Users")
    pod = pod_uid("inventory")
    apply(secret("reader", password="reader-1"), database("inventory", users=[READER, WRITER])); wait("users", lambda: users_ready("inventory"))
    sql("inventory", "create schema app; create table app.later(id serial, v text)")
    for t in ("marker", "app.later"):
        as_user("inventory", "reader", f"select * from {t}"); as_user("inventory", "writer", f"insert into {t}(v) values('w'); update {t} set v = 'x' where v = 'w'; delete from {t} where v = 'x'")
        for u, q in (("reader", f"insert into {t}(v) values('w')"), ("reader", f"delete from {t}"), ("writer", f"truncate {t}"), ("writer", f"alter table {t} add w int")): refused("must be owner" if "alter" in q else "permission denied", as_user, "inventory", u, q)
    for u, q in (("reader", "select nextval('app.later_id_seq')"), ("reader", "create table w()"), ("writer", "create table w()"), ("writer", "create table app.w()")): refused("permission denied", as_user, "inventory", u, q)
    apply(database("inventory", users=[READER | {"access": "ReadWrite"}, WRITER | {"access": "ReadOnly"}])); wait("changed access", lambda: users_ready("inventory"))
    as_user("inventory", "reader", "insert into app.later(v) values('kept')"); refused("permission denied", as_user, "inventory", "writer", "delete from app.later")
    apply(secret("reader", password="reader-2"), database("inventory", users=[READER, READER | {"name": "app"}, WRITER | {"name": "late", "passwordSecretRef": "late"}]))
    wait("broken users", lambda: users_ready("inventory", "False")); st = status("neondatabase", "inventory"); log(" ", st["message"])
    assert st["phase"] == "Degraded" and ready("neondatabase", "inventory")[0] and [u["ready"] for u in st["users"]] == [True, False, False] and st["message"].startswith("users: app: ") and 'late: waiting for Secret "late"' in st["message"], st
    refused("authentication failed", login, "inventory", "writer", "writer-1"); assert not k("get", "secret", "inventory-connection-writer", "--ignore-not-found")
    login("inventory", "reader", "reader-2"); refused("authentication failed", login, "inventory", "reader", "reader-1"); refused("permission denied", as_user, "inventory", "reader", "delete from app.later")
    apply(database("inventory", users=[READER, WRITER])); wait("users", lambda: users_ready("inventory")); apply(secret("reader", password="reader-3"))
    wait("new password", lambda: login("inventory", "reader", "reader-3") == "1", 120); refused("authentication failed", login, "inventory", "reader", "reader-2"); apply(*SECRETS())
    assert as_user("inventory", "writer", "select v from app.later") == "kept" and pod == pod_uid("inventory")
    PASSWORDS["inventory"] = "changed"; apply(*SECRETS()); wait("new owner password", lambda: sql("inventory", "select 1") == "1", 120); refused("authentication failed", login, "inventory", "app", "s3cret-inventory")
    assert pod == pod_uid("inventory"); log("  ok, without a restart")
    apply(secret("inventory-auth", username="intruder", password="changed")); reason("neondatabase", "inventory", "OwnerMismatch"); st = status("neondatabase", "inventory")
    assert st["phase"] == "Blocked" and "intruder" not in json.dumps(st) and condition("neondatabase", "inventory", "Available") == "True" and sql("inventory", "select 1") == "1", st
    apply(*SECRETS()); wait("inventory", lambda: ready("neondatabase", "inventory")); wait("users", lambda: users_ready("inventory")); as_user("inventory", "reader", "select 1"); log("  ok, the owner has a new password and kept its name")

    log("Shared, own and adopted instances")
    shared = instance("inventory"); assert shared.startswith("home-pg19-") and instance("orders").startswith("home-pg18-")
    apply(notes := database("notes", users=[READER]), own := database("own", memory="384Mi"), clash := database("clash", authSecretRef="inventory-auth"))
    for d in ("notes", "own"): wait(d, lambda: ready("neondatabase", d)); sql(d, f"create table marker(v text); insert into marker values('{d}-1')")
    neighbours_apart("inventory", "notes"); assert instance("own").startswith("own-pg19-") and pod == pod_uid("inventory")
    refused("permission denied for database", login, "inventory", "reader", "reader-2", host="notes", name="notes")
    wait("taken user name", lambda: users_ready("notes", "False")); assert "another role in the instance has this name" in status("neondatabase", "notes")["message"]; notes = database("notes"); apply(notes)
    reason("neondatabase", "clash", "NameConflict"); k("delete", "neondatabase", "clash", "--timeout=60s")
    for q in ("create role x replication", "create database x", "alter role app replication", "grant neon_superuser to notes", "alter role app password 'x'", "select pg_read_file('/etc/passwd')"): refused("ERROR", sql, "notes", q)
    limits = lambda d: (get("pod", compute(d))["spec"]["containers"][0]["resources"]["limits"]["memory"], sql(d, "show shared_buffers"), sql(d, "select datconnlimit from pg_database where datname = current_database()"))
    assert limits("notes") == ("512Mi", "128MB", "20") and limits("own") == ("384Mi", "128MB", "-1"), (limits("notes"), limits("own"))
    own = database("own", memory="640Mi"); apply(own); wait("more memory", lambda: limits("own") == ("640Mi", "160MB", "-1")); assert markers_of("own") == ["own-1"]
    apply(adopted(shared)); wait("adopted", lambda: limits("inventory")[0] == "600Mi"); wait("inventory", lambda: ready("neondatabase", "inventory")); pod = pod_uid("inventory")
    k("delete", "neondatabase", "notes", "--timeout=120s"); refused("authentication failed", login, "notes", None, None, host="inventory", name="notes")
    apply(notes); reason("neondatabase", "notes", "AdoptionRequired"); notes = database("notes", adoptExisting=True); apply(notes); wait("notes", lambda: ready("neondatabase", "notes")); assert markers_of("notes") == ["notes-1"]
    apply(database("brief", deletionPolicy="Delete")); wait("brief", lambda: ready("neondatabase", "brief")); sql("brief", "create role by_migration; create table marker(v text)"); k("delete", "neondatabase", "brief", "--timeout=120s")
    assert sql("inventory", "select count(*) from pg_database where datname like 'brief%'") == "0" == sql("inventory", "select count(*) from pg_roles where rolname like '%brief%' or rolname = 'by_migration'")
    apply(database("brief", memory="384Mi", deletionPolicy="Delete")); wait("brief", lambda: ready("neondatabase", "brief")); gone = instance("brief"); tenant = status("neondatabase", "brief")["tenantID"]
    k("delete", "neoninstance", gone, "--wait=false"); reason("neoninstance", gone, "DatabasesExist"); assert sql("brief", "select 1") == "1"
    k("delete", "neondatabase", "brief", "--timeout=180s"); k("wait", f"neoninstance/{gone}", "--for=delete", "--timeout=60s"); assert not objects(f"home/pageserver/tenants/{tenant}/") and not objects(f"home/safekeeper/{tenant}/")
    neighbours_apart("inventory", "notes"); assert markers_of("inventory") == ["inventory-1"] and pod == pod_uid("inventory") and get("neoninstance", shared)["spec"] == adopted(shared)["spec"]
    log("  ok, and neighbours stayed untouched"); log("  memory:", sh("docker", "exec", f"{NAME}-control-plane", "sh", "-c", "crictl stats -o table | grep compute"))

    log("Delete and adopt a database")
    old = instance("orders"); k("delete", "neondatabase", "orders", "--timeout=120s"); k("wait", f"neoninstance/{old}", "--for=delete", "--timeout=60s"); apply(database("orders")); reason("neondatabase", "orders", "AdoptionRequired"); assert status("neondatabase", "orders")["phase"] == "Blocked"
    broken = location("backups/") | {"bucket": "missing"}; apply(database("orders", adoptExisting=True, backup={"schedule": "* * * * *", "storage": broken}))
    wait("failed backup", lambda: (condition("neondatabase", "orders", "LastBackupSucceeded") == "False", status("neondatabase", "orders")), 300)
    st = status("neondatabase", "orders"); log(" ", st["message"])
    assert st["phase"] == "Degraded" and st["message"].startswith("backup: Job orders-backup-") and st["message"].endswith("failed in container upload") and ready("neondatabase", "orders")[0], st
    assert "backup: Job" in k("get", "events", "--field-selector", "type=Warning,involvedObject.name=orders")
    apply(database("orders", adoptExisting=True, backup={"schedule": "* * * * *", "storage": location("backups/")}))
    wait("orders", lambda: ready("neondatabase", "orders")); assert sql("orders", "select v from marker") == "orders-1" and instance("orders") == old
    wait("logical backup", lambda: "backups/orders/" in s3("http://127.0.0.1:19000/databases?list-type=2&prefix=backups%2F"), 240)
    wait("backup status", lambda: (condition("neondatabase", "orders", "LastBackupSucceeded") == "True" and "lastSuccessTime" in status("neondatabase", "orders")["backup"], status("neondatabase", "orders")))
    apply(database("orders", adoptExisting=True)); log("  ok, and a scheduled dump was uploaded")

    log("Branch and point in time")
    sql("inventory", "insert into marker values('kept')"); time.sleep(2); then = sql("inventory", "select to_char(now() at time zone 'utc', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"')"); time.sleep(2)
    sql("inventory", "delete from marker where v = 'kept'; insert into marker values('mistake')"); s = time.time()
    past, copy = database("past", source={"databaseID": "inventory", "time": then}, users=[READER | {"passwordSecretRef": "writer"}]), database("copy", source={"databaseID": "inventory"}, deletionPolicy="Delete")
    apply(past, copy, database("future", authSecretRef="past-auth", source={"databaseID": "inventory", "time": "2099-01-01T00:00:00Z"}))
    for d in ("past", "copy"): wait(d, lambda: ready("neondatabase", d))
    log(f"  both ready after {time.time() - s:.0f}s"); reason("neondatabase", "future", "TimeInFuture"); k("delete", "neondatabase", "future", "--timeout=120s")
    assert markers_of("past") == ["inventory-1", "kept"] and markers_of("copy") == ["inventory-1", "mistake"]
    assert k("get", "secret", "past-connection", "-o", "go-template={{.data.dbname | base64decode}}") == "inventory"
    login("inventory", "reader", "reader-2"); login("past", "reader", "writer-1")
    for d in ("past", "copy"): assert sql(d, "select string_agg(datname, ' ' order by datname) from pg_database where not datistemplate") == "inventory postgres" and sql(d, "select count(*) from pg_roles where rolname ~ 'notes'") == "0"
    for d, u, pw in (("copy", "reader", "reader-2"), ("copy", "writer", "writer-1"), ("past", "reader", "reader-2"), ("past", "writer", "writer-1")): refused("authentication failed", login, d, u, pw)
    sql("copy", "insert into marker values('copy-1')"); sql("inventory", "delete from marker where v = 'mistake'"); sql("past", "create table own(i int); insert into own values(1)")
    apply(database("leaf", source={"databaseID": "copy"}, deletionPolicy="Delete")); wait("leaf", lambda: ready("neondatabase", "leaf"))
    assert (markers_of("inventory"), markers_of("copy"), markers_of("leaf")) == (["inventory-1"], ["copy-1", "inventory-1", "mistake"], ["copy-1", "inventory-1", "mistake"])
    try: apply(database("copy", source={"databaseID": "orders"})); raise AssertionError("source was changed")
    except RuntimeError as e: assert "source is immutable" in str(e), e
    log("  ok, histories are independent")

    log("Delete data of branches")
    timelines = {d: f"home/pageserver/tenants/{tenants['inventory']}/timelines/{get('neondatabase', d)['status']['timelineID']}/" for d in ("copy", "leaf", "inventory")}
    wait("branches in S3", lambda: all(objects(t) for t in timelines.values()))
    k("delete", "neondatabase", "copy", "--wait=false"); reason("neondatabase", "copy", "HasBranches"); assert markers_of("leaf") == ["copy-1", "inventory-1", "mistake"]
    k("delete", "neondatabase", "leaf", "--timeout=120s"); k("wait", "neondatabase/copy", "--for=delete", "--timeout=120s")
    wait("remote deletion", lambda: not objects(timelines["copy"]) and not objects(timelines["leaf"])); assert objects(timelines["inventory"]) and markers_of("inventory") == ["inventory-1"]
    log("  ok, only the branches are gone")

    log("Restore a dump of PostgreSQL 18 into 19")
    apply(database("restored", memory="384Mi", source={"databaseID": "orders", "dumps": location("backups/")}, deletionPolicy="Delete")); wait("restored", lambda: ready("neondatabase", "restored"))
    assert markers_of("restored") == ["orders-1"]; sql("restored", "insert into marker values('writable')"); sql("restored", "create index on marker(v)")
    gone = get("neondatabase", "restored")["status"]["tenantID"]; k("delete", "pod", "home-pageserver"); time.sleep(3)
    for o in (("neoncluster", "home"), ("neondatabase", "restored")): wait(f"{o}", lambda: ready(*o))
    k("delete", "neondatabase", "restored", "--timeout=180s"); wait("tenant deletion", lambda: not objects(f"home/pageserver/tenants/{gone}/") and not objects(f"home/safekeeper/{gone}/"))
    apply(database("restored", authSecretRef="restored-auth", source={"databaseID": "orders", "time": "2020-01-01T00:00:00Z", "dumps": location("backups/")}, deletionPolicy="Delete")); reason("neondatabase", "restored", "ImportFailed")
    k("delete", "neondatabase", "restored", "--timeout=180s"); assert markers_of("notes") == ["notes-1"]; log("  ok, and its data was deleted again")

    log("Refuse a move before anything stops")
    shop = lambda version=19, user="buyer", **spec: database("shop", postgresVersion=version, users=[{"name": user, "access": "ReadOnly", "passwordSecretRef": "buyer"}], **spec)
    apply(shop(18, "reader")); wait("shop", lambda: ready("neondatabase", "shop")); wait("users", lambda: users_ready("shop")); old = instance("shop"); assert old == instance("orders")
    sql("shop", "create extension pg_trgm; create role clerk login password 'clerk-1'; grant connect on database shop to clerk; create schema till; grant usage, create on schema till to clerk; alter role clerk set statement_timeout = '7s'")
    sql("shop", "create table till.sales(id serial, v text); insert into till.sales(v) select g::text from generate_series(1, 200000) g; alter table till.sales owner to clerk; create table ticks(id bigserial primary key); grant insert on ticks to clerk; grant usage on sequence ticks_id_seq to clerk; create table marker(v text); insert into marker values('shop-1')")
    pods = {d: pod_uid(d) for d in ("orders", "inventory")}; psql = lambda q: k("exec", compute("shop"), "--", "psql", "-h", "127.0.0.1", "-p", "55433", "-U", "cloud_admin", "-d", "shop", "-c", q)
    def refuses(why, spec):
        apply(spec); reason("neondatabase", "shop", why); assert condition("neondatabase", "shop", "Available") == "True" and sql("shop", "select v from marker") == "shop-1" and instance("shop") == old; log(" ", status("neondatabase", "shop")["message"])
    refuses("NameConflict", shop(19, "reader")); refuses("InstanceMissing", shop(18, instanceRef="nowhere")); psql("create extension amcheck"); refuses("ExtensionUnavailable", shop()); psql("drop extension amcheck")
    apply(database("inventory", postgresVersion=18, users=[READER, WRITER])); reason("neondatabase", "inventory", "DowngradeUnsupported"); assert sql("inventory", "select 1") == "1"
    apply(shop(18), database("inventory", users=[READER, WRITER])); wait("shop", lambda: ready("neondatabase", "shop")); wait("inventory", lambda: ready("neondatabase", "inventory"))

    log("Upgrade PostgreSQL 18 to 19, with a failed import first")
    sql("shop", "create table other(i int); create function fine() returns bool language sql as 'select count(*) = 0 from other'; create table broken(i int check (fine())); insert into broken values(1)")
    client = Client("shop"); s = time.time(); apply(shop()); reason("neondatabase", "shop", "MoveFailed"); log(f"  failed after {time.time() - s:.0f}s:", status("neondatabase", "shop")["message"])
    wait("the old database", lambda: condition("neondatabase", "shop", "Available") == "True", 30); assert instance("shop") == old; login("shop", "clerk", "clerk-1"); job = get("job", "shop-move")["metadata"]["uid"]
    time.sleep(45); assert job == get("job", "shop-move")["metadata"]["uid"] and ready("neondatabase", "shop")[1] == "MoveFailed"; log(f"  no commits for {client.stop():.0f}s, then no further attempt")
    sql("shop", "drop table broken"); drawn = sql("shop", "select last_value from till.sales_id_seq"); earlier = sql("shop", "select to_char(now() at time zone 'utc', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"')"); time.sleep(2); sql("shop", "insert into marker values('shop-2')")
    client = Client("shop"); s = time.time(); k("delete", "job", "shop-move"); wait("upgrade", lambda: (ready("neondatabase", "shop")[0] is True and instance("shop") == shared, status("neondatabase", "shop")), 600); time.sleep(3)
    log(f"  upgraded in {time.time() - s:.0f}s, no commits for {client.stop():.0f}s, {len(client.acked)} acknowledged and none lost")

    def intact():
        wait("users", lambda: users_ready("shop")); assert sql("shop", "show server_version_num").startswith("19") and markers_of("shop") == ["shop-1", "shop-2"] and sql("shop", "select count(*) from till.sales") == "200000", markers_of("shop")
        as_user("shop", "buyer", "select count(*) from marker"); refused("permission denied", as_user, "shop", "buyer", "delete from marker"); refused("permission denied for database" if instance("shop") == shared else "authentication failed", login, "shop", None, None, host="inventory", name="inventory")
        clerk = lambda q: sh(*psql_cmd("shop", "clerk", "clerk-1"), "-c", q)
        assert clerk("show statement_timeout") == "7s" and int(clerk("select nextval('till.sales_id_seq')")) > int(drawn); clerk("insert into ticks default values"); refused("permission denied", clerk, "select * from marker"); clerk("create table till.new(); drop table till.new")
    intact(); assert pods == {d: pod_uid(d) for d in pods}; copies = lambda d: sql(d, "select string_agg(datallowconn::text, ' ') from pg_database where datname like 'shop.%'")
    assert copies("orders") == "false" and sql("orders", "select count(*) from pg_roles where rolname in ('shop', 'clerk', 'buyer')") == "0"; log("  ok, neighbours kept running and the old copy is closed")
    apply(database("before", source={"databaseID": "shop", "time": earlier}, deletionPolicy="Delete")); reason("neondatabase", "before", "VersionMismatch"); k("delete", "neondatabase", "before", "--timeout=60s")
    apply(database("before", postgresVersion=18, source={"databaseID": "shop", "time": earlier}, deletionPolicy="Delete")); wait("before", lambda: ready("neondatabase", "before"))
    assert markers_of("before") == ["shop-1"] and sql("before", "select count(*) from pg_database where not datistemplate") == "2"; k("delete", "neondatabase", "before", "--timeout=180s"); log("  a point in time before the upgrade comes from the old instance")

    log("Move to an own instance while the operator dies, and back to the closed copy")
    brief = lambda **spec: database("brief", deletionPolicy="Delete", **spec); leftover = lambda: sql("inventory", "select string_agg(datname::text || datallowconn::text, ' ') from pg_database where datname like 'brief%'")
    apply(brief()); wait("brief", lambda: ready("neondatabase", "brief")); assert instance("brief") == shared; sql("brief", "create role by_migration; create table marker(v text); insert into marker values('brief-1')")
    client = Client("shop"); apply(shop(memory="384Mi"), brief(memory="384Mi")); wait("copy", lambda: moving("shop", "Copying")); sh("kubectl", "-n", "neonops-system", "delete", "pod", "--all", "--wait=false")
    wait("own instance", lambda: (ready("neondatabase", "shop")[0] is True and instance("shop").startswith("shop-pg19-"), status("neondatabase", "shop")), 600); time.sleep(3); log(f"  no commits for {client.stop():.0f}s"); intact(); alone = instance("shop"); assert limits("shop") == ("384Mi", "128MB", "-1")
    wait("brief", lambda: (ready("neondatabase", "brief")[0] is True and instance("brief").startswith("brief-pg19-"), status("neondatabase", "brief")), 600); gone, tenant = instance("brief"), status("neondatabase", "brief")["tenantID"]
    sql("brief", "insert into marker values('brief-2')"); assert re.fullmatch(r"brief\.\w+false", leftover()), leftover(); wait("brief in S3", lambda: objects(f"home/pageserver/tenants/{tenant}/") > 0)
    client = Client("shop"); apply(shop(), brief(keepPreviousCopyFor="0d")); wait("back", lambda: (ready("neondatabase", "shop")[0] is True and instance("shop") == shared, status("neondatabase", "shop")), 600); time.sleep(3); log(f"  back, no commits for {client.stop():.0f}s"); intact()
    k("wait", f"neoninstance/{alone}", "--for=delete", "--timeout=120s"); assert copies("inventory") == "false" and pods == {d: pod_uid(d) for d in pods}; neighbours_apart("inventory", "shop"); log("  ok, the old copy did not collide")

    log("Delete the previous copies of another database that moved the same way")
    wait("copies", lambda: (instance("brief") == shared and [c.get("state") for c in registry()["databases"]["brief"]["old"]] == ["Deleted"] * 2, registry()["databases"]["brief"]), 600)
    assert ready("neondatabase", "brief")[0] and markers_of("brief") == ["brief-1", "brief-2"] and leftover() == "brieftrue" and sql("inventory", "select count(*) from pg_roles where rolname like 'brief.%' or rolname like 'by_migration.%'") == "0"
    k("wait", f"neoninstance/{gone}", "--for=delete", "--timeout=60s"); assert gone not in registry()["instances"] and not objects(f"home/pageserver/tenants/{tenant}/") and not objects(f"home/safekeeper/{tenant}/")
    assert copies("inventory") == copies("orders") == "false" and alone in registry()["instances"] and pods == {d: pod_uid(d) for d in pods} and markers_of("notes") == ["notes-1"]; intact()
    k("delete", "neondatabase", "brief", "--timeout=120s"); log("  ok, its own instance is gone, and in the shared one only its old copy")

    log("Load more data than the pageserver volume holds")
    seen, begin = segments(shared), lsn(sql("inventory", "select pg_current_wal_flush_lsn()"))
    for i in range(16): sql("inventory", f"{'create table big as' if i == 0 else 'insert into big'} select g + {i}*200000 as id, (select string_agg(md5(random()::text||g||n), '') from generate_series(1,18) n) as p from generate_series(1,200000) g"); seen |= segments(shared)
    check = "select count(*), sum(hashtext(p)::bigint), pg_size_pretty(pg_table_size('big')) from big"
    want = sql("inventory", check); log("  loaded", want)
    log("  cache:", sh("docker", "exec", f"{NAME}-control-plane", "df", "-h", "/mnt/cache").splitlines()[-1])
    sql("orders", "insert into marker values('orders-2')"); target = {d: lsn(sql(d, "select pg_current_wal_flush_lsn()")) for d in ids}; s = time.time()
    wait("remote durability", lambda: all(lsn(get("neondatabase", d)["status"]["recovery"]["recoverableLSN"]) >= target[d] for d in ids), 600)
    log(f"  recoverableLSN covers both databases after {time.time() - s:.0f}s")

    log("Archived WAL that nothing needs any more")
    seen |= segments(shared); written = (target["inventory"] >> 24) - (begin >> 24); log(f"  {written} segments written, {len(seen)} seen in the archive, {len(segments(shared))} there now"); assert len(seen) > written / 2; s = time.time()
    wait("trimmed archive", lambda: (len(left := segments(shared)) <= 2, left), 900); left = segments(shared)
    log(f"  {len(seen - left)} deleted, {len(left)} left after {time.time() - s:.0f}s"); assert sql("inventory", check) == want
    print(sh("sh", "-c", "kubectl -n neonops-system logs deploy/neonops | grep 'archived WAL' | tail -20", check=False), flush=True)

    log("Lose only the pageserver volume")
    sql("inventory", "insert into marker values('only-in-wal')"); at = lsn(sql("inventory", "select pg_current_wal_flush_lsn()"))
    durable = lsn(get("neondatabase", "inventory")["status"]["recovery"]["recoverableLSN"]); s = time.time()
    k("delete", "pvc", "home-pageserver-1", "--wait=false")
    wait("old volume released", lambda: sh("kubectl", "get", "pv", "small", "-o", "jsonpath={.status.phase}") == "Released")
    sh("docker", "exec", f"{NAME}-control-plane", "rm", "-rf", "/mnt/cache/data")
    sh("kubectl", "patch", "pv", "small", "--type=json", "-p", '[{"op":"remove","path":"/spec/claimRef"}]')
    time.sleep(3)
    for o in (("neoncluster", "home"), ("neondatabase", "inventory"), ("neondatabase", "orders")): wait(f"{o} with a new cache", lambda: ready(*o))
    log(f"  ready after {time.time() - s:.0f}s; the last commit was {'not ' if at > durable else ''}reported durable in S3 before")
    assert sql("inventory", "select v from marker where v = 'only-in-wal'") == "only-in-wal" and sql("inventory", check) == want
    assert ids == {d: get("neondatabase", d)["status"]["timelineID"] for d in ids} and get("neoncluster", "home")["status"]["epoch"] == 1
    log("  ok, no commit lost, no recovery request, same timelines")

    sql("inventory", "create table ticks(id bigserial primary key)")
    placed = {d: (instance(d), status("neondatabase", d)["tenantID"]) for d in (*ids, "notes", "own", "past")}
    dbs, markers = [adopted(shared), notes, own, database("inventory", users=[READER, WRITER]), database("orders", adoptExisting=True), past, shop(memory="384Mi")], ["orders-1", "orders-2"]
    # The second round recovers a database that was itself recovered.
    for epoch, seconds in ((1, 150), (2, 75)):
        log(f"GATE 3, round {epoch}: abrupt total loss during writes")
        w = subprocess.Popen(psql_cmd("inventory"), env=ENV, text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        before, acked, start = {int(i) for i in sql("inventory", "select id from ticks").split()}, [], time.time()
        asked = False
        while (late := time.time() - start - seconds) < 0 or epoch == 1 and not moving("shop", "Copying")[0]:  # The first loss hits a move.
            if late > 0 and not asked: apply(shop(memory="384Mi")); asked = True
            assert late < 120, "the move did not start"
            w.stdin.write("insert into ticks default values returning id;\nselect pg_current_wal_flush_lsn();\n"); w.stdin.flush()
            i = int(w.stdout.readline()); acked.append((i, lsn(w.stdout.readline().strip()), time.time())); time.sleep(0.05)
        recovery = status("neondatabase", "inventory")["recovery"]; claimed, promised = lsn(recovery["recoverableLSN"]), datetime.fromisoformat(recovery["recoverableTime"]).timestamp()
        killed = time.time(); sh("docker", "kill", f"{NAME}-control-plane"); w.kill(); sh("kind", "delete", "cluster", "--name", NAME); log("  cluster destroyed")

        kubernetes()
        apply(*SECRETS(), cluster(CREATE), *dbs); reason("neoncluster", "home", "ForeignOwner"); assert status("neoncluster", "home")["phase"] == "RecoveryRequired"; log("  unchanged manifests are refused")
        recover = cluster({"mode": "Recover", "requestID": f"rebuild-{epoch}", "expectedEpoch": epoch, "previousOwnerFenced": True}); s = time.time(); apply(recover)
        for d in placed: wait(d, lambda: ready("neondatabase", d), 300)
        log(f"  recovered in {time.time() - s:.0f}s")
        wait("shop", lambda: (ready("neondatabase", "shop")[0] is True and instance("shop") == alone, status("neondatabase", "shop")), 600); intact(); log(f"  the database that was {'being ' if epoch == 1 else ''}moved is complete after {time.time() - s:.0f}s")
        assert placed == {d: (instance(d), status("neondatabase", d)["tenantID"]) for d in placed} and limits("inventory")[0] == "600Mi"
        neighbours_apart("inventory", "notes"); assert (markers_of("notes"), markers_of("own")) == (["notes-1"], ["own-1"]); log("  every database is in its instance")
        assert sql("inventory", "select v from marker limit 1") == "inventory-1" and sql("orders", "select v from marker order by v").split() == markers
        got = sql("inventory", check); assert got == want, (got, want)
        have = {int(i) for i in sql("inventory", "select id from ticks").split()}
        lost = [(i, l, t) for i, l, t in acked if i not in have]
        assert markers_of("past") == ["inventory-1", "kept"] and sql("past", "select i from own") == "1"; log("  the branch kept its own history")
        apply(database("older", source={"databaseID": "inventory", "time": then}, deletionPolicy="Delete")); wait("older", lambda: ready("neondatabase", "older"))
        assert markers_of("older") == ["inventory-1", "kept"]; k("delete", "neondatabase", "older", "--timeout=120s"); log("  point in time reaches back across the recovery")
        wait("users", lambda: users_ready("inventory")); as_user("inventory", "writer", "insert into app.later(v) values('again')"); refused("permission denied", as_user, "inventory", "reader", "delete from app.later"); log("  users still work")
        assert before <= have, "rows from before this round are missing"
        assert not [i for i, l, _ in lost if l <= claimed], "a commit inside the claimed boundary is missing"
        assert not [i for i, _, t in lost if t <= promised], "a commit before recoverableTime is missing"
        log(f"  data intact; {len(lost)} of {len(acked)} acknowledged commits lost, the last {killed - min((t for *_, t in lost), default=killed):.0f}s")
        apply(recover); time.sleep(10); assert get("neoncluster", "home")["status"]["epoch"] == epoch + 1; log("  replayed request is a no-op")
        markers.append(f"orders-{epoch + 2}"); sql("orders", f"insert into marker values('{markers[-1]}')"); at = lsn(sql("orders", "select pg_current_wal_flush_lsn()"))
        for p in ("home-pageserver", "home-safekeeper"):
            k("delete", "pod", p); time.sleep(3)
            for o in (("neoncluster", "home"), ("neondatabase", "inventory"), ("neondatabase", "orders")): wait(f"{o} after {p}", lambda: ready(*o))
        assert sql("inventory", check) == want and sql("orders", "select v from marker order by v").split() == markers; log("  ordinary restarts after recovery ok")
        wait("remote durability", lambda: lsn(get("neondatabase", "orders")["status"]["recovery"]["recoverableLSN"]) >= at, 300)

    log("Delete a recovered database")
    reg = registry()["instances"]
    gone, kept = ([f"home/safekeeper/{reg[i]['tenantID']}/{t}/" for t in (*reg[i]["ancestors"], reg[i]["timelineID"])] for i in (instance("past"), shared)); assert len(gone) == 3 and objects(gone[0])
    k("patch", "neondatabase", "past", "--type=merge", "-p", '{"spec":{"deletionPolicy":"Delete"}}'); k("delete", "neondatabase", "past", "--timeout=180s")
    assert not any(map(objects, gone)) and objects(kept[0]) and sql("inventory", check) == want; log("  ok, no archived WAL of any of its timelines is left")
    k("patch", "neondatabase", "shop", "--type=merge", "-p", '{"spec":{"deletionPolicy":"Delete"}}'); k("delete", "neondatabase", "shop", "--timeout=300s")
    assert "shop" not in registry()["databases"] and alone not in registry()["instances"] and copies("orders") == copies("inventory") == "" and sql("orders", "select v from marker order by v").split() == markers and sql("inventory", check) == want
    log("  ok, a moved database takes its old copies along and nothing else")
    log("PASSED")
except BaseException as e:
    log("FAILED", type(e).__name__, e, "in lines", *(f.lineno for f in traceback.extract_tb(e.__traceback__))); diagnose()
    if "--keep" not in sys.argv: cleanup()
    sys.exit(1)
cleanup()
