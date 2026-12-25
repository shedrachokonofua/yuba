package engine

// vyosNative runs only on VyOS. It uses the vendor's ConfigSession and
// ConfigMgmt APIs (including the two flags used by the VyOS REST API for
// commit-confirm). Input is JSON data, never shell source. Only path-level
// changes, whole-tree hashes and fixed phase names leave the router.
const vyosNative = `
import fcntl, hashlib, json, os, shlex, signal, subprocess, sys, tempfile, time
from pathlib import Path
from vyos.configsession import ConfigSession
from vyos.config_mgmt import ConfigMgmt
from vyos.configtree import ConfigTree
from vyos.xml_ref import is_leaf, is_multi, is_tag, is_valueless

def read():
    # A dead transport must not hold the router lock indefinitely.
    signal.alarm(240)
    line = sys.stdin.readline()
    signal.alarm(0)
    if not line:
        raise EOFError()
    return json.loads(line)

def send(step, **data):
    print(json.dumps(dict(step=step, **data)), flush=True)

def check(ok, reason):
    if not ok:
        send(reason)
        raise SystemExit(1)

def run(*args):
    return subprocess.check_output(args, stdin=subprocess.DEVNULL, text=True, timeout=15).strip()

def fingerprint(tree):
    lines = sorted(tree.to_commands().splitlines())
    return hashlib.sha256("\n".join(lines).encode()).hexdigest()

def saved():
    return fingerprint(ConfigTree(Path("/config/config.boot").read_text()))

def active():
    return fingerprint(ConfigMgmt().active_config)

def timer():
    state = run("systemctl", "show", "commit-confirm.timer", "-p", "ActiveState", "-p", "InvocationID")
    fields = dict(line.split("=", 1) for line in state.splitlines())
    if fields["ActiveState"] == "inactive":
        return ""
    check(fields["ActiveState"] == "active" and fields["InvocationID"], "pending")
    return fields["InvocationID"]

def assemble(running, request):
    tree = ConfigTree(running.to_string())
    required = [p.split() for p in request.get("require", [])]
    for path in required:
        check(path and tree.exists(path), "missing_required")
    retained = required + [p.split() for p in request.get("preserve", [])]
    retained = [p for p in retained if p and tree.exists(p)]
    # Prune all unowned branches except the explicit retention list. Copying
    # whole nodes keeps secrets and multi-valued dynamic address groups local.
    def prune(path):
        roots = {line.split()[1] for line in tree.to_commands().splitlines() if line.strip()} if not path else ()
        for key in (tree.list_nodes(path) if path else roots):
            child = path + [key]
            if child in retained:
                continue
            if any(p[:len(child)] == child for p in retained):
                prune(child)
            else:
                tree.delete(child)
    prune([])
    tags = set()
    for line in request["commands"]:
        op, *path = shlex.split(line)
        check(op == "set" and len(path) >= 2, "native_load")
        value = None
        if is_leaf(path[:-1]) and not is_valueless(path[:-1]):
            value = path.pop()
        elif is_leaf(path):
            check(is_valueless(path), "native_load")
        multi = is_multi(path)
        if tree.exists(path):
            if value is None or value in tree.return_values(path):
                continue
            check(multi, "native_load")
        tree.set(path, value, replace=not multi)
        for i in range(1, len(path)):
            part = tuple(path[:i])
            if part not in tags and is_tag(list(part)):
                tags.add(part)
                if not tree.is_tag(list(part)):
                    tree.set_tag(list(part))
    return tree

def changes(m):
    text, code = m.compare(commands=True)
    check(code == 0, "native_compare")
    if text.strip() == "No changes between working and active configurations.":
        return []
    result = []
    for line in text.splitlines():
        if not line.strip():
            continue
        op, *parts = shlex.split(line)
        check(op in ("set", "delete"), "native_compare")
        # Stop at the schema's first leaf, regardless of quoting or leaf
        # name. This includes encrypted-password and future credentials.
        path = []
        for word in parts:
            path.append(word)
            if is_leaf(path):
                break
        result.append(" ".join([op] + path))
    return sorted(result)

def trust(ca, repair=False):
    pub = Path("/config/ssh-ca/step-ca.pub").read_text().split()
    check(len(pub) >= 2 and pub[1] == ca, "trust_missing")
    unit = "ssh@default.service"
    patch = "/config/scripts/patch-sshd-config.sh"
    dropin = run("systemctl", "show", unit, "-p", "ExecStartPre", "--value")
    check("path=" + patch + " " in dropin and os.access(patch, os.X_OK), "trust_missing")
    if repair:
        # Login/SSH commits regenerate sshd_config without ExecStartPre.
        # Keep the original SSH session open while replaying the pinned hook.
        run("sudo", "-n", patch)
        run("sudo", "-n", "/usr/sbin/sshd", "-t", "-f", "/run/sshd/sshd_config")
        run("sudo", "-n", "systemctl", "restart", unit)
    actual = run("sudo", "-n", "/usr/sbin/sshd", "-T", "-f", "/run/sshd/sshd_config").splitlines()
    check("trustedusercakeys /run/sshd/trusted_user_ca" in actual and
          "authorizedprincipalsfile /etc/ssh/auth_principals/%u" in actual and
          Path("/run/sshd/trusted_user_ca").read_text().split()[:2] == pub[:2], "trust_missing")

def workloads(tree):
    # VyOS otherwise warns and silently skips a missing container image.
    root = ["container", "name"]
    if not tree.exists(root):
        return {}
    result = {}
    for name in tree.list_nodes(root):
        path = root + [name]
        if not tree.exists(path + ["disable"]):
            result[name] = (tree.return_value(path + ["image"]), tree.exists(path + ["health-check", "command"]))
    return result

def verify_containers(containers):
    deadline = time.monotonic() + 45
    for name, (image, health_required) in containers.items():
        expected = run("sudo", "-n", "podman", "image", "inspect", "--format", "{{.Id}}", "--", image)
        while True:
            try:
                info = json.loads(run("sudo", "-n", "podman", "container", "inspect", "--", name))[0]
                state = info["State"]
                health = state.get("Health") or state.get("Healthcheck") or {}
                status = health.get("Status", "")
                if (state["Running"] and info["Image"] == expected and
                    (status == "healthy" or (not health_required and not status))):
                    break
            except subprocess.CalledProcessError:
                pass
            check(time.monotonic() < deadline, "not_running")
            time.sleep(2)

def transaction():
    req = read()
    # Directory locks are process-scoped. No lockfile, timer or config
    # artifact is written during a preview.
    fd = os.open("/config", os.O_DIRECTORY | os.O_RDONLY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        check(False, "locked")
    check(not timer(), "pending")
    session = ConfigSession(os.getpid(), app="yuba")
    running = ConfigMgmt().active_config
    before = fingerprint(running)
    check(before == saved(), "unsaved")
    trust(req["ca"])
    desired = assemble(running, req)
    with tempfile.NamedTemporaryFile(mode="w") as config:
        config.write(desired.to_string())
        config.flush()
        session.load_config(config.name)
    m = ConfigMgmt()
    after = fingerprint(m.working_config)
    check(after == fingerprint(desired), "native_load")
    check(fingerprint(m.active_config) == before, "stale")
    diff = changes(m)
    containers = workloads(m.working_config)
    send("compare", active=before, candidate=after, diff=diff, containers=bool(containers))
    step = read()
    if step == "discard":
        session.discard()
        send("discard")
        return
    if diff:
        def preflight():
            check(before == active() == saved() and not timer(), "stale")
            for image, _ in containers.values():
                check(image and subprocess.call(["sudo", "-n", "podman", "image", "exists", "--", image],
                      stdin=subprocess.DEVNULL, timeout=15) == 0, "image_missing")
            ssh = any(d.split()[1:3] in (["service", "ssh"], ["system", "login"]) for d in diff)
            # A soft rollback can regenerate sshd again without the CA hook.
            # For SSH edits the saved config must return through the boot path.
            check(m.max_revisions > 0 and (not ssh or m.reboot_unconfirmed), "rollback_unsafe")
            return ssh
        if step == "preflight":
            preflight()
            send("preflight")
            step = read()
        check(step == "commit", "stale")
        ssh = preflight()
        env = session.get_session_env()
        env.update(IN_COMMIT_CONFIRM="t", COMMIT_CONFIRM_TIME="5")
        started = time.monotonic()
        try:
            session.commit_confirm(minutes=5)
            session.commit()
        finally:
            env.pop("IN_COMMIT_CONFIRM", None)
            env.pop("COMMIT_CONFIRM_TIME", None)
        token = timer()
        check(token and active() == after and saved() == before, "commit_unverified")
        send("commit")
        # Repair immediately, even while the runner is recording its receipt.
        trust(req["ca"], repair=ssh)
        step = read()
    else:
        session.discard()
        trust(req["ca"])
    check(step == "trust", "stale")
    send("trust")
    if containers:
        check(read() == "containers", "stale")
        verify_containers(containers)
        send("containers")
    if diff:
        check(read() == "confirm", "stale")
        # ConfigMgmt.confirm() returns success even for 'No confirm pending'.
        # Bind to our timer and full active/saved pair with a minute of margin.
        check(active() == after and saved() == before and timer() == token and
              time.monotonic() - started < 240, "stale")
        result = session.confirm()
        check("timer stopped" in result and not timer(), "stale")
        send("confirm")
        check(read() == "save" and active() == after and saved() == before and not timer(), "stale")
        session.save_config("/config/config.boot")
        send("save")
    check(read() == "readback" and active() == saved() == after and not timer(), "stale")
    send("readback")

try:
    transaction()
except EOFError:
    pass
except Exception:
    send("failure")
`
