import email.utils
import json
import logging
import os
import re
import sys
import time
import traceback
import urllib.request
import uuid
from logging.handlers import RotatingFileHandler
from pathlib import Path

try:
    import msvcrt
except ImportError:
    msvcrt = None

os.environ.setdefault("OCI_PYTHON_SDK_NO_SERVICE_IMPORTS", "1")

import oci.circuit_breaker
import oci.config
import oci.core
import oci.exceptions
import oci.identity
import oci.pagination
import oci.retry
from oci.core import models

HOME = Path.home()
LOG_PATH = HOME / "a1-retry.log"
RESULT_PATH = HOME / "a1-result.txt"
STATUS_PATH = HOME / "a1-status.json"
LOCK_PATH = HOME / "a1-retry.lock"
PUBKEY_PATH = HOME / ".ssh" / "oci_main.pub"

NAME = "Main"
EXPECTED_REGION = "ap-mumbai-1"
SHAPE = "VM.Standard.A1.Flex"
OCPUS = 2.0
MEMORY_GBS = 12.0
BOOT_GBS = 200

MAX_TOTAL_OCPUS = 2.0
MAX_TOTAL_MEMORY_GBS = 12.0
MAX_TOTAL_STORAGE_GBS = 200.0
MAX_A1_INSTANCES = 2

DIRECT_PROBE_INTERVAL = 120
MIN_LAUNCH_GAP = 60
INITIAL_LAUNCH_BLOCK = 60
RATE_BLOCK_START = 900
RATE_BLOCK_MAX = 1800
SLEEP_TRANSIENT = 30
MAX_TRANSIENT = 10
NET_BACKOFF_START = 30
NET_BACKOFF_MAX = 300
RUNNING_POLLS = 90
RUNNING_POLL_INTERVAL = 10
PUBLIC_IP_TRIES = 60
PUBLIC_IP_INTERVAL = 5
CLOCK_CHECK_INTERVAL = 3600
CLOCK_MAX_SKEW = 120
COMPARTMENT_REFRESH_INTERVAL = 600

CHECK_ONLY = "--check" in sys.argv[1:]
RUN_SECONDS = int(os.environ.get("RUN_SECONDS", "0") or "0")

CAPACITY_RE = re.compile(
    r"out of (host )?capacity|OutOfHostCapacity|OutOfCapacity|capacity unavailable|"
    r"insufficient (host )?capacity|no (available )?capacity|capacity (is )?(not available|unavailable)",
    re.I,
)
RATE_RE = re.compile(r"TooManyRequests|too many requests", re.I)
BILLING_RE = re.compile(
    r"subscription|billing|payment|upgrade (is )?in progress|trial (has )?expired|account is (not active|suspended)",
    re.I,
)
FATAL_CODES = frozenset(
    {
        "NotAuthenticated",
        "SignUpRequired",
        "NotAuthorized",
        "NotAuthorizedOrNotFound",
        "NotAuthorizedOrResourceAlreadyExists",
        "NotFound",
        "InvalidParameter",
        "CannotParseRequest",
        "MissingParameter",
        "MethodNotAllowed",
        "NotAllowed",
        "ResourceLocked",
        "ExternalServerIncorrectState",
        "LimitExceeded",
        "QuotaExceeded",
        "ServiceLimitExceeded",
        "IncorrectState",
        "Conflict",
        "LockConflict",
        "RelatedResourceNotAuthorizedOrNotFound",
    }
)
TRANSIENT_CODES = frozenset(
    {
        "InternalError",
        "InternalServerError",
        "ServiceUnavailable",
        "ExternalServerUnreachable",
        "BadGateway",
        "GatewayTimeout",
    }
)

class SafeRotatingFileHandler(RotatingFileHandler):
    def emit(self, record):
        try:
            rollover_failed = False
            if self.shouldRollover(record):
                try:
                    self.doRollover()
                except OSError:
                    self.stream = None
                    rollover_failed = True
            if rollover_failed:
                try:
                    if os.path.getsize(self.baseFilename) >= self.maxBytes * 3:
                        return
                except OSError:
                    pass
            logging.FileHandler.emit(self, record)
        except Exception:
            self.handleError(record)


logger = logging.getLogger("a1-retry")
logger.setLevel(logging.INFO)
_formatter = logging.Formatter("%(asctime)s %(message)s", "%Y-%m-%d %H:%M:%S")
try:
    _fh = SafeRotatingFileHandler(LOG_PATH, maxBytes=5 * 1024 * 1024, backupCount=3, encoding="utf-8")
    _fh.setFormatter(_formatter)
    logger.addHandler(_fh)
except Exception:
    pass
if sys.stdout is not None:
    _sh = logging.StreamHandler(sys.stdout)
    _sh.setFormatter(_formatter)
    logger.addHandler(_sh)

_STATUS = {
    "state": "starting",
    "polls": 0,
    "launch_attempts": 0,
    "rate_limit_hits": 0,
    "last_capacity_result": "",
    "last_error": "",
    "start_time": time.time(),
    "last_update_time": 0.0,
    "next_allowed_launch_time": None,
    "public_ip": "",
}


HEARTBEAT_SECONDS = 30


def update_status(_tries=1, **fields):
    try:
        _STATUS.update(fields)
        tries = max(1, int(_tries))
        tmp = STATUS_PATH.with_name(f"{STATUS_PATH.name}.{os.getpid()}.tmp")
        for attempt in range(tries):
            try:
                _STATUS["last_update_time"] = time.time()
                tmp.write_text(json.dumps(_STATUS, separators=(",", ":")), encoding="utf-8")
                os.replace(tmp, STATUS_PATH)
                return True
            except Exception:
                try:
                    tmp.unlink(missing_ok=True)
                except Exception:
                    pass
                if attempt + 1 < tries:
                    time.sleep(0.5)
        return False
    except Exception:
        return False


def wait_with_heartbeat(seconds):
    remaining = max(0.0, float(seconds))
    while remaining > 0:
        chunk = min(HEARTBEAT_SECONDS, remaining)
        time.sleep(chunk)
        remaining -= chunk
        update_status()


def log(msg):
    logger.info(msg)


class FatalError(RuntimeError):
    pass


def fail(msg):
    log(msg)
    if not update_status(_tries=5, state="fatal_error", last_error=str(msg)[:200]):
        log("WARNING: final fatal_error status write failed")
    return 1


def acquire_lock():
    try:
        handle = open(LOCK_PATH, "a+")
        handle.seek(0, os.SEEK_END)
        if handle.tell() == 0:
            handle.write("lock\n")
            handle.flush()
        handle.seek(0)
        if msvcrt is not None:
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        return handle
    except OSError:
        return None


def is_consuming_state(state):
    return str(state or "").upper() != "TERMINATED"


def active_compartment_ids(ident, tenancy):
    ids = [tenancy]
    compartments = oci.pagination.list_call_get_all_results(
        ident.list_compartments,
        compartment_id=tenancy,
        compartment_id_in_subtree=True,
        access_level="ANY",
    ).data
    for comp in compartments:
        if str(getattr(comp, "lifecycle_state", "") or "").upper() == "ACTIVE" and comp.id not in ids:
            ids.append(comp.id)
    return ids


def list_all_instances(compute, compartment_ids):
    instances = []
    for compartment_id in compartment_ids:
        instances.extend(
            oci.pagination.list_call_get_all_results(compute.list_instances, compartment_id=compartment_id).data
        )
    return instances


def measure_storage(block, compartment_ids, ads):
    total = 0.0
    for compartment_id in compartment_ids:
        volumes = oci.pagination.list_call_get_all_results(block.list_volumes, compartment_id=compartment_id).data
        for vol in volumes:
            if is_consuming_state(vol.lifecycle_state):
                total += float(vol.size_in_gbs or 0)
        for ad in ads:
            boot_volumes = oci.pagination.list_call_get_all_results(
                block.list_boot_volumes, availability_domain=ad, compartment_id=compartment_id
            ).data
            for vol in boot_volumes:
                if is_consuming_state(vol.lifecycle_state):
                    total += float(vol.size_in_gbs or 0)
    return total


def summarize_a1(instances):
    live = [i for i in instances if i.shape == SHAPE and is_consuming_state(i.lifecycle_state)]
    ocpus = sum(float((i.shape_config.ocpus if i.shape_config else 0) or 0) for i in live)
    memory = sum(float((i.shape_config.memory_in_gbs if i.shape_config else 0) or 0) for i in live)
    return live, ocpus, memory


def main_instances(instances):
    return [i for i in instances if i.display_name == NAME and is_consuming_state(i.lifecycle_state)]


def wrong_shape_main(mains):
    return next((i for i in mains if getattr(i, "shape", None) != SHAPE), None)


def launch_details(tenancy, ad, subnet_id, image_id, pubkey):
    return models.LaunchInstanceDetails(
        compartment_id=tenancy,
        availability_domain=ad,
        display_name=NAME,
        shape=SHAPE,
        shape_config=models.LaunchInstanceShapeConfigDetails(ocpus=OCPUS, memory_in_gbs=MEMORY_GBS),
        source_details=models.InstanceSourceViaImageDetails(
            image_id=image_id, boot_volume_size_in_gbs=BOOT_GBS
        ),
        create_vnic_details=models.CreateVnicDetails(
            subnet_id=subnet_id, assign_public_ip=True, assign_private_dns_record=True
        ),
        metadata={"ssh_authorized_keys": pubkey},
        is_pv_encryption_in_transit_enabled=True,
    )


def classify_service_error(exc):
    code = str(getattr(exc, "code", "") or "")
    status = getattr(exc, "status", None)
    message = str(getattr(exc, "message", "") or "")
    text = f"{code} {message}"
    if code in ("LimitExceeded", "QuotaExceeded", "ServiceLimitExceeded"):
        return "fatal"
    if BILLING_RE.search(text):
        return "fatal"
    if code in ("TooManyRequests", "Throttled") or status == 429 or RATE_RE.search(text):
        return "rate"
    capacity_worded = bool(CAPACITY_RE.search(message))
    plausible = status is None or status in (400, 429) or (isinstance(status, int) and 500 <= status < 600)
    if capacity_worded and code not in ("LimitExceeded", "QuotaExceeded", "ServiceLimitExceeded", "InvalidatedRetryToken") and plausible:
        return "capacity"
    if code == "InvalidatedRetryToken":
        return "token"
    if code in FATAL_CODES or status in (400, 401, 403, 404, 405, 409):
        return "fatal"
    if code in TRANSIENT_CODES or (isinstance(status, int) and 500 <= status < 600) or status == 408:
        return "transient"
    return "fatal"


def classify_exception(exc):
    if isinstance(exc, oci.exceptions.ServiceError):
        return classify_service_error(exc)
    if isinstance(exc, (TypeError, ValueError, KeyError, AttributeError, NameError, ImportError)):
        return "fatal"
    return "transient"


def backoff_wait(count):
    return min(NET_BACKOFF_MAX, NET_BACKOFF_START * (2 ** min(max(count - 1, 0), 4)))


def fetch_clock_offset():
    offsets = []
    for url in ("https://cloud.oracle.com", "https://www.oracle.com", "https://oracle.com"):
        try:
            req = urllib.request.Request(url, method="HEAD", headers={"User-Agent": "a1-retry/5.0"})
            with urllib.request.urlopen(req, timeout=4.0) as resp:
                date_hdr = resp.headers.get("Date")
                if date_hdr:
                    server_ts = email.utils.parsedate_to_datetime(date_hdr).timestamp()
                    offsets.append(server_ts - time.time())
        except Exception:
            continue
    if not offsets:
        return None
    return min(offsets, key=abs)


def check_clock():
    offset = fetch_clock_offset()
    if offset is None:
        log("Clock check: could not reach Oracle web endpoints; skipping (not blocking).")
        return True
    if abs(offset) > CLOCK_MAX_SKEW:
        log(f"WARNING: local clock is off by {offset:+.1f}s (limit {CLOCK_MAX_SKEW}s; OCI signing rejects >300s). Launch attempts paused until clock is fixed.")
        update_status(last_error=f"local clock off by {offset:+.0f}s (limit {CLOCK_MAX_SKEW}s); launches paused")
        return False
    log(f"Clock check OK: local clock offset {offset:+.1f}s")
    if str(_STATUS.get("last_error", "")).startswith("local clock off"):
        update_status(last_error="")
    return True


def resolve_resources(cfg):
    tenancy = cfg["tenancy"]
    compute = oci.core.ComputeClient(cfg, retry_strategy=oci.retry.NoneRetryStrategy(), circuit_breaker_strategy=oci.circuit_breaker.NoCircuitBreakerStrategy())
    net = oci.core.VirtualNetworkClient(cfg, retry_strategy=oci.retry.NoneRetryStrategy(), circuit_breaker_strategy=oci.circuit_breaker.NoCircuitBreakerStrategy())
    ident = oci.identity.IdentityClient(cfg, retry_strategy=oci.retry.NoneRetryStrategy(), circuit_breaker_strategy=oci.circuit_breaker.NoCircuitBreakerStrategy())
    block = oci.core.BlockstorageClient(cfg, retry_strategy=oci.retry.NoneRetryStrategy(), circuit_breaker_strategy=oci.circuit_breaker.NoCircuitBreakerStrategy())

    configured_region = cfg.get("region")
    if configured_region != EXPECTED_REGION:
        raise RuntimeError(
            f"configured region {configured_region!r} is not {EXPECTED_REGION}; refusing to launch outside the expected home region"
        )

    subs = ident.list_region_subscriptions(tenancy).data
    home_region = next((s.region_name for s in subs if getattr(s, "is_home_region", False)), None)
    if home_region != EXPECTED_REGION:
        raise RuntimeError(
            f"tenancy home region {home_region!r} is not {EXPECTED_REGION}; refusing to launch because Always Free compute exists only in the home region"
        )

    ads = [a.name for a in ident.list_availability_domains(compartment_id=tenancy).data]
    if not ads:
        raise RuntimeError("No availability domains returned for the tenancy")
    compartment_ids = active_compartment_ids(ident, tenancy)

    vcns = oci.pagination.list_call_get_all_results(
        net.list_vcns, compartment_id=tenancy, display_name="Main-VCN"
    ).data
    vcn = next((v for v in vcns if v.display_name == "Main-VCN"), None)
    if vcn is None:
        raise RuntimeError("VCN 'Main-VCN' was not found")
    subnets = oci.pagination.list_call_get_all_results(
        net.list_subnets, compartment_id=tenancy, vcn_id=vcn.id, display_name="public subnet-Main-VCN"
    ).data
    subnet = next((s for s in subnets if s.display_name == "public subnet-Main-VCN"), None)
    if subnet is None:
        raise RuntimeError("Subnet 'public subnet-Main-VCN' was not found")
    if getattr(subnet, "prohibit_public_ip_on_vnic", False):
        raise RuntimeError("Subnet prohibits public IPs on VNICs; cannot assign a public IP")

    all_images = oci.pagination.list_call_get_all_results(
        compute.list_images,
        compartment_id=tenancy,
        operating_system="Canonical Ubuntu",
        operating_system_version="24.04",
        shape=SHAPE,
        lifecycle_state="AVAILABLE",
        sort_by="TIMECREATED",
        sort_order="DESC",
    ).data
    images = [img for img in all_images if "minimal" not in str(img.display_name or "").lower()]
    if not images:
        raise RuntimeError("No available non-Minimal Canonical Ubuntu 24.04 aarch64 image found")

    return {
        "cfg": cfg,
        "tenancy": tenancy,
        "compute": compute,
        "net": net,
        "ident": ident,
        "block": block,
        "ads": ads,
        "compartment_ids": compartment_ids,
        "subnet_id": subnet.id,
        "image_id": images[0].id,
        "image_name": images[0].display_name,
        "home_region": home_region,
    }


def run_check(ctx):
    print("CHECK MODE: read-only; no launch requests will be sent")
    print(f"region: {ctx['cfg'].get('region')}")
    print(f"home region: {ctx['home_region'] or 'unknown'}")
    print(f"availability domains: {', '.join(ctx['ads'])}")
    print(f"compartments: {len(ctx['compartment_ids'])} active (root + children)")
    print(f"image: {ctx['image_name']} ({ctx['image_id']})")
    print(f"subnet: {ctx['subnet_id']}")
    try:
        instances = list_all_instances(ctx["compute"], ctx["compartment_ids"])
        mains = main_instances(instances)
        wrong_shape = wrong_shape_main(mains)
        if wrong_shape:
            print(f"WARNING: live instance named {NAME} has unexpected shape {wrong_shape.shape}, expected {SHAPE}: {wrong_shape.id}")
        live_a1, used_ocpu, used_mem = summarize_a1(instances)
        print(f"instances: {len(instances)} total; named {NAME}: {len(mains)}; live A1 usage: {used_ocpu:g} OCPU / {used_mem:g} GB across {len(live_a1)} instance(s)")
        for inst in instances:
            print(f"  - {inst.display_name} | {inst.shape} | {inst.lifecycle_state} | {inst.id}")
    except Exception as exc:
        print(f"instances: ERROR {type(exc).__name__}: {exc}")
    try:
        storage = measure_storage(ctx["block"], ctx["compartment_ids"], ctx["ads"])
        print(f"block+boot storage: {storage:g} GB used of {int(MAX_TOTAL_STORAGE_GBS)} GB")
    except Exception as exc:
        print(f"storage: ERROR {type(exc).__name__}: {exc}")
    offset = fetch_clock_offset()
    print(f"clock offset: {'unknown (unreachable)' if offset is None else f'{offset:+.1f}s'}")


def wait_for_running(compute, iid):
    state = None
    for _ in range(RUNNING_POLLS):
        try:
            state = compute.get_instance(iid).data.lifecycle_state
        except Exception as exc:
            if classify_exception(exc) == "fatal":
                raise FatalError(f"get_instance failed fatally for {iid}: {type(exc).__name__}: {str(exc)[:200]}") from exc
            log(f"get_instance error: {type(exc).__name__}: {str(exc)[:200]}")
        if state == "RUNNING":
            return state
        if state in ("TERMINATING", "TERMINATED", "STOPPED", "STOPPING"):
            return state
        wait_with_heartbeat(RUNNING_POLL_INTERVAL)
    return state


def fetch_public_ip(compute, net, tenancy, iid):
    compartment_id = None
    for _ in range(PUBLIC_IP_TRIES):
        try:
            if compartment_id is None:
                compartment_id = compute.get_instance(iid).data.compartment_id
            attachments = compute.list_vnic_attachments(compartment_id=compartment_id, instance_id=iid).data
            for attachment in attachments:
                if getattr(attachment, "lifecycle_state", "ATTACHED") != "ATTACHED" or not attachment.vnic_id:
                    continue
                vnic = net.get_vnic(attachment.vnic_id).data
                if getattr(vnic, "is_primary", True) and vnic.public_ip:
                    return vnic.public_ip
        except Exception as exc:
            code = str(getattr(exc, "code", "") or "")
            if classify_exception(exc) == "fatal" and code not in ("NotFound", "NotAuthorizedOrNotFound"):
                raise FatalError(f"public IP lookup failed fatally for {iid}: {type(exc).__name__}: {str(exc)[:200]}") from exc
            log(f"public IP lookup error: {type(exc).__name__}: {str(exc)[:200]}")
        wait_with_heartbeat(PUBLIC_IP_INTERVAL)
    return None


def resolve_with_retry(cfg, deadline=None):
    failures = 0
    while True:
        if deadline is not None and time.monotonic() >= deadline:
            log(f"Run window ({RUN_SECONDS}s) finished during startup; exiting cleanly.")
            update_status(state="hunting", last_error="")
            return None
        try:
            return resolve_resources(cfg)
        except oci.exceptions.ServiceError as exc:
            if classify_service_error(exc) == "fatal":
                raise
            failures += 1
            wait_s = backoff_wait(failures)
            msg = f"setup lookup failed ({exc.status} {exc.code}: {str(exc.message)[:200]}); retrying in {wait_s}s"
            log(msg)
            update_status(state="hunting", last_error=msg[:200])
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    continue
                wait_s = min(wait_s, remaining)
            wait_with_heartbeat(wait_s)
        except (oci.exceptions.RequestException, oci.exceptions.ConnectTimeout) as exc:
            failures += 1
            wait_s = backoff_wait(failures)
            msg = f"setup lookup failed ({type(exc).__name__}: {str(exc)[:200]}); retrying in {wait_s}s"
            log(msg)
            update_status(state="hunting", last_error=msg[:200])
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    continue
                wait_s = min(wait_s, remaining)
            wait_with_heartbeat(wait_s)

def main():
    if CHECK_ONLY:
        try:
            cfg = oci.config.from_file()
            ctx = resolve_resources(cfg)
        except oci.exceptions.ServiceError as exc:
            print(f"FATAL: {exc.status} {exc.code}: {exc.message}")
            sys.exit(1)
        except Exception as exc:
            print(f"FATAL: {type(exc).__name__}: {exc}")
            sys.exit(1)
        run_check(ctx)
        return 0

    lock = acquire_lock()
    if lock is None:
        print("Another retry loop is already running.")
        sys.exit(1)

    _STATUS.update(
        {
            "state": "hunting",
            "polls": 0,
            "launch_attempts": 0,
            "rate_limit_hits": 0,
            "last_capacity_result": "",
            "last_error": "",
            "start_time": time.time(),
            "last_update_time": 0.0,
            "next_allowed_launch_time": None,
            "public_ip": "",
        }
    )
    update_status()

    if not PUBKEY_PATH.is_file():
        msg = f"missing SSH public key file {PUBKEY_PATH}"
        log(f"FATAL: {msg}")
        update_status(_tries=5, state="fatal_error", last_error=msg)
        sys.exit(1)
    try:
        pubkey = PUBKEY_PATH.read_text(encoding="utf-8").strip()
    except OSError as exc:
        msg = f"could not read SSH public key file {PUBKEY_PATH}: {exc}"
        log(f"FATAL: {msg}")
        update_status(_tries=5, state="fatal_error", last_error=msg[:200])
        sys.exit(1)
    if not pubkey.startswith("ssh-ed25519 "):
        msg = f"{PUBKEY_PATH} does not look like an ssh-ed25519 public key"
        log(f"FATAL: {msg}")
        update_status(_tries=5, state="fatal_error", last_error=msg)
        sys.exit(1)
    if pubkey.count("PRIVATE KEY") > 0:
        msg = f"{PUBKEY_PATH} looks like a private key; refusing"
        log(f"FATAL: {msg}")
        update_status(_tries=5, state="fatal_error", last_error=msg)
        sys.exit(1)

    try:
        cfg = oci.config.from_file()
    except Exception as exc:
        msg = f"setup failed: {type(exc).__name__}: {exc}"
        log(f"FATAL: {msg}")
        log(traceback.format_exc())
        update_status(_tries=5, state="fatal_error", last_error=msg[:200])
        sys.exit(1)
    run_deadline = time.monotonic() + RUN_SECONDS if RUN_SECONDS > 0 else None
    try:
        ctx = resolve_with_retry(cfg, run_deadline)
    except KeyboardInterrupt:
        log("Stopped by user (Ctrl+C) during startup.")
        update_status(state="stopped", last_error="Stopped by user (Ctrl+C)")
        sys.exit(130)
    except oci.exceptions.ServiceError as exc:
        msg = f"setup/auth failed: {exc.status} {exc.code}: {exc.message}"
        log(f"FATAL: {msg}")
        update_status(_tries=5, state="fatal_error", last_error=msg[:200])
        sys.exit(1)
    except Exception as exc:
        msg = f"setup failed: {type(exc).__name__}: {exc}"
        log(f"FATAL: {msg}")
        log(traceback.format_exc())
        update_status(_tries=5, state="fatal_error", last_error=msg[:200])
        sys.exit(1)

    if ctx is None:
        return 0

    tenancy = ctx["tenancy"]
    compute = ctx["compute"]
    net = ctx["net"]
    block = ctx["block"]
    ident = ctx["ident"]
    ads = ctx["ads"]
    compartment_ids = ctx["compartment_ids"]
    subnet_id = ctx["subnet_id"]
    image_id = ctx["image_id"]
    image_name = ctx["image_name"]
    if RUN_SECONDS > 0:
        launch_block_until = time.time()
        last_launch = time.time()
    else:
        launch_block_until = time.time() + INITIAL_LAUNCH_BLOCK
        last_launch = time.time()
    rate_block = RATE_BLOCK_START
    log(
        f"Retry loop v5.4 started: pid={os.getpid()} name={NAME} shape={SHAPE} {int(OCPUS)}/{int(MEMORY_GBS)} boot={BOOT_GBS}GB "
        f"AD={','.join(ads)} direct_probe_only={DIRECT_PROBE_INTERVAL}s (no capacity-report polling)"
        + (f" window={RUN_SECONDS}s" if RUN_SECONDS > 0 else "")
    )
    log(f"Image: {image_name} ({image_id})")
    if ctx["home_region"]:
        log(f"Home region verified: {ctx['home_region']} (region={cfg.get('region')})")
    log(f"Compartments counted: {len(compartment_ids)} active (root + children)")
    log(
        f"Guardrails: A1 max {int(MAX_TOTAL_OCPUS)} OCPU / {int(MAX_TOTAL_MEMORY_GBS)} GB, "
        f"storage max {int(MAX_TOTAL_STORAGE_GBS)} GB (boot {BOOT_GBS} GB), shape {SHAPE} only"
    )
    if RUN_SECONDS > 0:
        log(f"Run window: {RUN_SECONDS}s; first direct probe due after ~{DIRECT_PROBE_INTERVAL}s; no restart cooldown")
        deadline = run_deadline
    else:
        log(f"Launch cooldown: no launch attempts for {INITIAL_LAUNCH_BLOCK}s after start")
        deadline = None

    def sleep_until(ts):
        remaining = ts - time.time()
        if deadline is not None:
            remaining = min(remaining, max(0.0, deadline - time.monotonic()))
        if remaining > 0:
            wait_with_heartbeat(remaining)

    clock_ok = check_clock()
    last_clock_check = time.time()
    last_compartment_refresh = time.time()

    poll_no = 0
    attempts = 0
    rate_limit_hits = 0
    transient = 0
    listfail = 0
    usage_fails = 0
    pending_token = None
    pending_ad = None
    probe_index = 0
    update_status(
        state="hunting",
        polls=0,
        launch_attempts=0,
        rate_limit_hits=0,
        last_capacity_result="",
        last_error="",
        next_allowed_launch_time=max(launch_block_until, last_launch + MIN_LAUNCH_GAP),
        public_ip="",
    )

    try:
        while True:
            if deadline is not None and time.monotonic() >= deadline:
                log(f"Run window ({RUN_SECONDS}s) finished with no instance; exiting cleanly.")
                update_status(state="hunting", last_error="")
                return 0
            poll_no += 1
            if time.time() - last_clock_check >= CLOCK_CHECK_INTERVAL:
                clock_ok = check_clock()
                last_clock_check = time.time()

            try:
                now_comp = time.time()
                if now_comp - last_compartment_refresh >= COMPARTMENT_REFRESH_INTERVAL:
                    try:
                        compartment_ids = active_compartment_ids(ident, tenancy)
                        last_compartment_refresh = now_comp
                        log(f"Compartments refreshed: {len(compartment_ids)} active (root + children)")
                    except Exception as exc:
                        last_compartment_refresh = now_comp
                        log(
                            f"periodic compartment refresh failed ({type(exc).__name__}: {str(exc)[:200]}); "
                            f"using cached {len(compartment_ids)} compartment(s); pre-launch refresh still required"
                        )
                instances = list_all_instances(compute, compartment_ids)
            except Exception as exc:
                kind = classify_exception(exc)
                if kind == "fatal":
                    return fail(f"FATAL instance list error on poll {poll_no} - stopping: {type(exc).__name__}: {str(exc)[:300]}")
                listfail += 1
                wait_s = backoff_wait(listfail)
                log(f"instance list failed (#{listfail}, {kind}): {type(exc).__name__}: {str(exc)[:300]}; not launching; retrying in {wait_s}s")
                update_status(
                    polls=poll_no,
                    last_capacity_result="ERROR",
                    last_error=f"instance list failed: {type(exc).__name__}",
                    next_allowed_launch_time=max(launch_block_until, last_launch + MIN_LAUNCH_GAP),
                )
                sleep_until(time.time() + wait_s)
                continue
            listfail = 0

            iid = None
            mains = main_instances(instances)
            if mains:
                bad_main = wrong_shape_main(mains)
                if bad_main:
                    return fail(
                        f"FATAL: live instance named '{NAME}' has unexpected shape {bad_main.shape} (expected {SHAPE}): "
                        f"{bad_main.id} (state {bad_main.lifecycle_state}); refusing to treat it as success or launch another."
                    )
                chosen = mains[0]
                chosen_state = str(chosen.lifecycle_state or "").upper()
                update_status(polls=poll_no, next_allowed_launch_time=None)
                if chosen_state == "TERMINATING":
                    log(f"Instance '{NAME}' is TERMINATING ({chosen.id}); waiting for it to fully terminate before any new launch.")
                    sleep_until(time.time() + 20)
                    continue
                iid = chosen.id
                pending_token = None
                pending_ad = None
                transient = 0
                log(f"Instance '{NAME}' already exists: {iid} (state {chosen.lifecycle_state})")
            else:
                if RESULT_PATH.exists():
                    try:
                        RESULT_PATH.unlink()
                        log("Cleared stale result file from an earlier run (no live Main instance).")
                    except OSError:
                        pass
                now = time.time()
                if now < launch_block_until:
                    update_status(
                        polls=poll_no,
                        next_allowed_launch_time=launch_block_until,
                    )
                    log(f"poll {poll_no}: launch cooldown {int(launch_block_until - now)}s remaining")
                    sleep_until(launch_block_until)
                    continue
                due_at = last_launch + max(DIRECT_PROBE_INTERVAL, MIN_LAUNCH_GAP)
                if now < due_at:
                    update_status(
                        polls=poll_no,
                        next_allowed_launch_time=due_at,
                    )
                    log(f"poll {poll_no}: next direct launch probe in {int(due_at - now)}s")
                    sleep_until(due_at)
                    continue
                if pending_token is not None and pending_ad:
                    target_ad = pending_ad
                else:
                    target_ad = ads[probe_index % len(ads)]
                    probe_index = (probe_index + 1) % len(ads)
                source = "direct launch probe"
                if not clock_ok:
                    log(f"poll {poll_no}: direct probe due ({target_ad}), but local clock is unsafe; skipping launch")
                    if time.time() - last_clock_check >= 120:
                        clock_ok = check_clock()
                        last_clock_check = time.time()
                    sleep_until(time.time() + 30)
                    continue
                update_status(
                    polls=poll_no,
                    last_capacity_result="PROBING",
                    next_allowed_launch_time=launch_block_until,
                )

                try:
                    compartment_ids = active_compartment_ids(ident, tenancy)
                    last_compartment_refresh = time.time()
                except Exception as exc:
                    kind = classify_exception(exc)
                    if kind == "fatal":
                        return fail(f"FATAL pre-launch compartment refresh failed - stopping: {type(exc).__name__}: {str(exc)[:300]}")
                    listfail += 1
                    wait_s = backoff_wait(listfail)
                    log(f"pre-launch compartment refresh failed (#{listfail}, {kind}): {type(exc).__name__}: {str(exc)[:300]}; not launching; retrying in {wait_s}s")
                    update_status(polls=poll_no, last_capacity_result="ERROR", last_error=f"pre-launch compartment refresh failed: {type(exc).__name__}")
                    sleep_until(time.time() + wait_s)
                    continue

                try:
                    fresh = list_all_instances(compute, compartment_ids)
                except Exception as exc:
                    kind = classify_exception(exc)
                    if kind == "fatal":
                        return fail(f"FATAL pre-launch instance list error - stopping: {type(exc).__name__}: {str(exc)[:300]}")
                    listfail += 1
                    wait_s = backoff_wait(listfail)
                    log(f"pre-launch instance list failed (#{listfail}, {kind}): {type(exc).__name__}: {str(exc)[:300]}; not launching; retrying in {wait_s}s")
                    update_status(polls=poll_no, last_capacity_result="ERROR", last_error=f"pre-launch instance list failed: {type(exc).__name__}")
                    sleep_until(time.time() + wait_s)
                    continue

                fresh_mains = main_instances(fresh)
                if fresh_mains:
                    bad_main = wrong_shape_main(fresh_mains)
                    if bad_main:
                        return fail(
                            f"FATAL: live instance named '{NAME}' has unexpected shape {bad_main.shape} (expected {SHAPE}): "
                            f"{bad_main.id} (state {bad_main.lifecycle_state}); refusing to treat it as success or launch another."
                        )
                    iid = fresh_mains[0].id
                    pending_token = None
                    pending_ad = None
                    transient = 0
                    log(f"Instance '{NAME}' appeared before launch: {iid} (state {fresh_mains[0].lifecycle_state}); not launching.")
                    update_status(polls=poll_no, last_capacity_result="INSTANCE_FOUND", public_ip="", next_allowed_launch_time=None)
                else:
                    live_a1, used_ocpu, used_mem = summarize_a1(fresh)
                    try:
                        storage = measure_storage(block, compartment_ids, ads)
                        usage_fails = 0
                    except Exception as exc:
                        kind = classify_exception(exc)
                        if kind == "fatal":
                            return fail(f"FATAL storage measurement error - stopping: {type(exc).__name__}: {str(exc)[:200]}")
                        usage_fails += 1
                        wait_s = backoff_wait(usage_fails)
                        log(f"storage check failed (#{usage_fails}, {kind}): {type(exc).__name__}: {str(exc)[:200]}; not launching; retrying in {wait_s}s")
                        update_status(polls=poll_no, last_error=f"storage check failed: {type(exc).__name__}")
                        sleep_until(time.time() + wait_s)
                        continue

                    violations = []
                    if used_ocpu + OCPUS > MAX_TOTAL_OCPUS:
                        violations.append(f"A1 OCPUs {used_ocpu:g}+{OCPUS:g} would exceed {MAX_TOTAL_OCPUS:g}")
                    if used_mem + MEMORY_GBS > MAX_TOTAL_MEMORY_GBS:
                        violations.append(f"A1 memory {used_mem:g}+{MEMORY_GBS:g} GB would exceed {MAX_TOTAL_MEMORY_GBS:g} GB")
                    if storage + BOOT_GBS > MAX_TOTAL_STORAGE_GBS:
                        violations.append(f"storage {storage:g}+{BOOT_GBS:g} GB would exceed {MAX_TOTAL_STORAGE_GBS:g} GB")
                    if len(live_a1) >= MAX_A1_INSTANCES:
                        violations.append(f"already {len(live_a1)} Always Free A1 instance(s); limit {MAX_A1_INSTANCES}")
                    if violations:
                        return fail("FATAL guardrail: refusing to launch - request would exceed Always Free ceilings: " + "; ".join(violations))
                    log(
                        f"Guardrails OK: A1 usage {used_ocpu:g}/{int(MAX_TOTAL_OCPUS)} OCPU, {used_mem:g}/{int(MAX_TOTAL_MEMORY_GBS)} GB; "
                        f"boot+block storage {storage:g}/{int(MAX_TOTAL_STORAGE_GBS)} GB; projecting +{int(OCPUS)} OCPU/+{int(MEMORY_GBS)} GB/+{BOOT_GBS} GB"
                    )

                    token = pending_token or str(uuid.uuid4())
                    attempts += 1
                    last_launch = time.time()
                    update_status(
                        polls=poll_no,
                        launch_attempts=attempts,
                        last_error="",
                        next_allowed_launch_time=max(launch_block_until, last_launch + MIN_LAUNCH_GAP),
                    )
                    log(f"attempt {attempts}: {source} in {target_ad} -> launching (retry-token {token[:8]})")
                    try:
                        resp = compute.launch_instance(
                            launch_details(tenancy, target_ad, subnet_id, image_id, pubkey),
                            opc_retry_token=token,
                        )
                        pending_token = None
                        pending_ad = None
                        rate_block = RATE_BLOCK_START
                        transient = 0
                        iid = resp.data.id
                        log(f"CREATED on attempt {attempts}: {iid} (state {resp.data.lifecycle_state})")
                        update_status(
                            polls=poll_no,
                            launch_attempts=attempts,
                            last_error="",
                            next_allowed_launch_time=None,
                        )
                    except oci.exceptions.ServiceError as exc:
                        kind = classify_service_error(exc)
                        text = f"{exc.status} {exc.code}: {exc.message}"
                        if kind == "capacity":
                            pending_token = None
                            pending_ad = None
                            transient = 0
                            log(f"attempt {attempts}: capacity gone before launch (no capacity); next direct probe in {DIRECT_PROBE_INTERVAL}s")
                            update_status(
                                polls=poll_no,
                                launch_attempts=attempts,
                                last_capacity_result="OUT_OF_HOST_CAPACITY",
                                last_error=f"attempt {attempts}: out of host capacity",
                                next_allowed_launch_time=max(launch_block_until, last_launch + DIRECT_PROBE_INTERVAL),
                            )
                            continue
                        if kind == "rate":
                            pending_token = None
                            pending_ad = None
                            transient = 0
                            rate_limit_hits += 1
                            retry_after = None
                            headers = getattr(exc, "headers", None) or {}
                            raw = headers.get("retry-after") or headers.get("Retry-After")
                            if raw and str(raw).strip().isdigit():
                                retry_after = int(str(raw).strip())
                            wait_s = rate_block
                            if retry_after:
                                wait_s = max(wait_s, retry_after)
                            launch_block_until = time.time() + wait_s
                            log(
                                f"attempt {attempts}: rate limited ({text[:200]}), blocking launches {wait_s}s "
                                f"(retry-after header={retry_after})"
                            )
                            update_status(
                                polls=poll_no,
                                launch_attempts=attempts,
                                rate_limit_hits=rate_limit_hits,
                                last_error=f"rate limited; launches blocked {wait_s}s",
                                next_allowed_launch_time=max(launch_block_until, last_launch + MIN_LAUNCH_GAP),
                            )
                            rate_block = min(rate_block * 2, RATE_BLOCK_MAX)
                            continue
                        if kind == "fatal":
                            pending_token = None
                            pending_ad = None
                            return fail(f"FATAL error on attempt {attempts} - stopping, nothing to retry: {text}")
                        if kind == "token":
                            pending_token = None
                            pending_ad = None
                            transient += 1
                            log(f"attempt {attempts}: retry token rejected ({text[:200]}), minting new token and reconciling ({transient}/{MAX_TRANSIENT})")
                        else:
                            pending_token = token
                            pending_ad = target_ad
                            transient += 1
                            log(f"attempt {attempts}: unusual error ({transient}/{MAX_TRANSIENT}): {text[:300]}; retrying with same token after reconcile")
                        update_status(
                            polls=poll_no,
                            launch_attempts=attempts,
                            last_error=f"attempt {attempts}: {kind} error",
                            next_allowed_launch_time=max(launch_block_until, last_launch + MIN_LAUNCH_GAP),
                        )

                        sleep_until(time.time() + 10)
                        try:
                            found = main_instances(list_all_instances(compute, compartment_ids))
                        except Exception as rexc:
                            rkind = classify_exception(rexc)
                            if rkind == "fatal":
                                return fail(f"FATAL cannot reconcile after ambiguous launch - stopping: {type(rexc).__name__}: {str(rexc)[:200]}")
                            listfail += 1
                            wait_s = backoff_wait(listfail)
                            log(f"cannot reconcile after ambiguous launch (#{listfail}, {rkind}): {type(rexc).__name__}: {str(rexc)[:200]}; not launching again until instance list works; retrying in {wait_s}s")
                            update_status(polls=poll_no, last_error=f"reconcile failed: {type(rexc).__name__}")
                            sleep_until(time.time() + wait_s)
                            continue
                        if found:
                            bad_main = wrong_shape_main(found)
                            if bad_main:
                                return fail(
                                    f"FATAL: live instance named '{NAME}' has unexpected shape {bad_main.shape} (expected {SHAPE}): "
                                    f"{bad_main.id} (state {bad_main.lifecycle_state}); refusing to treat it as success or launch another."
                                )
                            iid = found[0].id
                            pending_token = None
                            pending_ad = None
                            transient = 0
                            log(f"Launch reported an error, but instance exists: {iid}")
                            update_status(polls=poll_no, last_capacity_result="INSTANCE_FOUND")
                        else:
                            if transient >= MAX_TRANSIENT:
                                return fail(f"Stopping after {MAX_TRANSIENT} consecutive unusual errors so we can inspect.")
                            sleep_until(time.time() + SLEEP_TRANSIENT)
                            continue
                    except Exception as exc:
                        pending_token = token
                        pending_ad = target_ad
                        transient += 1
                        log(f"attempt {attempts}: unexpected error ({transient}/{MAX_TRANSIENT}): {type(exc).__name__}: {str(exc)[:300]}; retrying with same token after reconcile")
                        log(traceback.format_exc())
                        update_status(
                            polls=poll_no,
                            launch_attempts=attempts,
                            last_error=f"attempt {attempts}: unexpected error {type(exc).__name__}",
                            next_allowed_launch_time=max(launch_block_until, last_launch + MIN_LAUNCH_GAP),
                        )
                        if isinstance(exc, (TypeError, ValueError, KeyError, AttributeError, NameError, ImportError)):
                            return fail("Non-network programming/config error - stopping.")
                        sleep_until(time.time() + 10)
                        try:
                            found = main_instances(list_all_instances(compute, compartment_ids))
                        except Exception as rexc:
                            rkind = classify_exception(rexc)
                            if rkind == "fatal":
                                return fail(f"FATAL cannot reconcile after ambiguous launch - stopping: {type(rexc).__name__}: {str(rexc)[:200]}")
                            listfail += 1
                            wait_s = backoff_wait(listfail)
                            log(f"cannot reconcile after ambiguous launch (#{listfail}, {rkind}): {type(rexc).__name__}: {str(rexc)[:200]}; not launching again until instance list works; retrying in {wait_s}s")
                            update_status(polls=poll_no, last_error=f"reconcile failed: {type(rexc).__name__}")
                            sleep_until(time.time() + wait_s)
                            continue
                        if found:
                            bad_main = wrong_shape_main(found)
                            if bad_main:
                                return fail(
                                    f"FATAL: live instance named '{NAME}' has unexpected shape {bad_main.shape} (expected {SHAPE}): "
                                    f"{bad_main.id} (state {bad_main.lifecycle_state}); refusing to treat it as success or launch another."
                                )
                            iid = found[0].id
                            pending_token = None
                            pending_ad = None
                            transient = 0
                            log(f"Launch reported an error, but instance exists: {iid}")
                            update_status(polls=poll_no, last_capacity_result="INSTANCE_FOUND")
                        else:
                            if transient >= MAX_TRANSIENT:
                                return fail(f"Stopping after {MAX_TRANSIENT} consecutive unusual errors so we can inspect.")
                            sleep_until(time.time() + SLEEP_TRANSIENT)
                            continue

            if not iid:
                continue

            log(f"Waiting for RUNNING: {iid}")
            state = wait_for_running(compute, iid)
            log(f"Instance state: {state}")
            if state == "RUNNING":
                public_ip = fetch_public_ip(compute, net, tenancy, iid)
                try:
                    RESULT_PATH.write_text(
                        f"instance_id={iid}\npublic_ip={public_ip or 'PENDING'}\n", encoding="utf-8"
                    )
                    log(f"Result saved to {RESULT_PATH}")
                except OSError as exc:
                    log(f"WARNING: instance is RUNNING but result file could not be written ({type(exc).__name__}: {exc})")
                if not update_status(
                    _tries=5,
                    state="got_instance",
                    polls=poll_no,
                    public_ip=public_ip or "",
                    last_error="",
                    next_allowed_launch_time=None,
                ):
                    log("WARNING: final got_instance status write failed after retries")
                log(f"PUBLIC IP: {public_ip}")
                if public_ip:
                    log(f'Done. SSH from your PC: ssh -i "$env:USERPROFILE\\.ssh\\oci_main" ubuntu@{public_ip}')
                return 0
            if state in ("TERMINATING", "TERMINATED"):
                log(f"WARNING: instance {iid} ended in {state} before RUNNING (likely async capacity fault); resuming hunt.")
                try:
                    RESULT_PATH.unlink(missing_ok=True)
                except OSError:
                    pass
                update_status(state="hunting", polls=poll_no, public_ip="", last_capacity_result=f"{state} before RUNNING")
                sleep_until(time.time() + 10)
                continue
            if state in ("STOPPED", "STOPPING"):
                log(f"WARNING: instance {iid} is {state}; it still holds the A1 allocation so no second instance will be launched. Start it from the console if needed.")
                update_status(state="hunting", polls=poll_no, last_error=f"instance {state} (still holds A1 allocation)")
                sleep_until(time.time() + 30)
                continue
            log(f"WARNING: instance {iid} did not reach RUNNING within timeout (last state {state}); keeping watch on it from the top of the loop; no second instance will be launched.")
            update_status(state="hunting", polls=poll_no, last_capacity_result=f"last state {state}")
            sleep_until(time.time() + 30)
            continue
    except FatalError as exc:
        return fail(f"FATAL: {exc}")
    except KeyboardInterrupt:
        log("Stopped by user (Ctrl+C). Safe to rerun: duplicate check prevents a second instance.")
        update_status(state="stopped", last_error="Stopped by user (Ctrl+C)")
        sys.exit(130)
    except Exception:
        log(f"FATAL: unexpected error in retry loop:\n{traceback.format_exc()}")
        update_status(_tries=5, state="fatal_error", last_error="unexpected error in retry loop (see log)")
        return 1


if __name__ == "__main__":
    sys.exit(main())
