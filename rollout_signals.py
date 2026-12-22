"""Bounded, read-only rollout identity and availability observations."""
import time

from kubernetes import client
from kubernetes.client.exceptions import ApiException
from tools import k8s_client
from rollout_incidents import AVAILABILITY_LOSS

_TIMEOUT = (1, 2)
_READERS = {"Deployment": "read_namespaced_deployment", "DaemonSet": "read_namespaced_daemon_set",
            "StatefulSet": "read_namespaced_stateful_set", "ReplicaSet": "read_namespaced_replica_set"}
_DRIVER_DEPLOYER = 'longhorn-driver-deployer'
_CSI = {"csi-attacher", "csi-provisioner", "csi-resizer", "csi-snapshotter", "longhorn-csi-plugin"}


def _get(obj, name, default=None):
    if isinstance(obj, dict):
        camel = name.split('_')[0] + ''.join(p.title() for p in name.split('_')[1:])
        return obj.get(name, obj.get(camel, default))
    return getattr(obj, name, default)


def _owner(obj):
    return next((o for o in (_get(_get(obj, 'metadata'), 'owner_references', []) or [])
                 if _get(o, 'controller') is True), None)


def _active(obj, kind):
    s, m, spec = _get(obj, 'status'), _get(obj, 'metadata'), _get(obj, 'spec')
    if not s or _get(s, 'observed_generation') is None:
        return False
    if _get(s, 'observed_generation') < _get(m, 'generation', 0):
        return False
    if kind == 'Deployment':
        return ((_get(s, 'updated_replicas') or 0) < _get(spec, 'replicas', 1) or
                any(_get(c, 'type') == 'Progressing' and _get(c, 'reason') == 'ReplicaSetUpdated'
                    for c in (_get(s, 'conditions', []) or [])))
    if kind == 'DaemonSet':
        return (_get(s, 'updated_number_scheduled') or 0) < (_get(s, 'desired_number_scheduled') or 0)
    return bool(_get(s, 'update_revision') and _get(s, 'current_revision') != _get(s, 'update_revision'))


def _counts(obj, kind):
    s, spec = _get(obj, 'status'), _get(obj, 'spec')
    if kind == 'DaemonSet':
        desired = _get(s, 'desired_number_scheduled')
        ready, updated = _get(s, 'number_available') or 0, _get(s, 'updated_number_scheduled') or 0
    else:
        desired = _get(spec, 'replicas', 1)
        ready, updated = _get(s, 'available_replicas') or 0, _get(s, 'updated_replicas') or 0
        if kind == 'StatefulSet':
            ready = _get(s, 'ready_replicas') or 0
    return ready, desired, updated


def _availability(obj, kind):
    status, meta = _get(obj, 'status'), _get(obj, 'metadata')
    observed = _get(status, 'observed_generation')
    if observed is None or observed < _get(meta, 'generation', 0):
        return None
    ready, desired, _ = _counts(obj, kind)
    if not isinstance(desired, int) or desired <= 0 or not isinstance(ready, int):
        return None
    return {"ready": ready, "desired": desired}


class RolloutSignals:
    def __init__(self, core=None, apps=None, custom=None, storage=None):
        self._core, self._apps, self._custom = core, apps, custom
        self._storage = storage
        self._api_client = None

    def _client(self, api_class):
        if self._api_client is None:
            k8s_client.init_client()
            configuration = client.Configuration.get_default_copy()
            configuration.retries = 0
            self._api_client = client.ApiClient(configuration)
        return api_class(self._api_client)

    def _read(self, namespace, kind, name):
        if self._apps is None:
            self._apps = self._client(client.AppsV1Api)
        return getattr(self._apps, _READERS[kind])(name, namespace, _request_timeout=_TIMEOUT)

    def identify(self, namespace, pod_name, uid, observed_pod=None):
        """Return an identity only when ownership and an active rollout are proven."""
        try:
            deadline = time.monotonic() + 4
            if observed_pod is None:
                if self._core is None:
                    self._core = self._client(client.CoreV1Api)
                observed_pod = self._core.read_namespaced_pod(pod_name, namespace, _request_timeout=_TIMEOUT)
            meta = _get(observed_pod, 'metadata')
            if not uid or _get(meta, 'uid') != uid or _get(meta, 'name') != pod_name or _get(meta, 'namespace') != namespace:
                return None
            owner = _owner(observed_pod)
            kind, name = _get(owner, 'kind'), _get(owner, 'name')
            if kind not in _READERS or not _get(owner, 'uid') or not name:
                return None
            obj = self._read(namespace, kind, name)
            if _get(_get(obj, 'metadata'), 'uid') != _get(owner, 'uid'):
                return None
            if kind == 'ReplicaSet':
                owner = _owner(obj)
                if _get(owner, 'kind') != 'Deployment' or not _get(owner, 'uid'):
                    return None
                kind, name = 'Deployment', _get(owner, 'name')
                obj = self._read(namespace, kind, name)
                if _get(_get(obj, 'metadata'), 'uid') != _get(owner, 'uid'):
                    return None
            member = name
            member_active = _active(obj, kind)
            longhorn = namespace == 'longhorn-system' and (name in _CSI or name in {'longhorn-manager', _DRIVER_DEPLOYER})
            if longhorn:
                if time.monotonic() >= deadline:
                    return None
                kind, name = 'DaemonSet', 'longhorn-manager'
                obj = self._read(namespace, kind, name)
            active = _active(obj, kind)
            if longhorn and not active:
                active = member_active
                if not active:
                    # A completed manager update may overlap an active CSI update.
                    for peer in sorted(_CSI - {member}):
                        if time.monotonic() >= deadline:
                            return None
                        peer_kind = 'DaemonSet' if peer == 'longhorn-csi-plugin' else 'Deployment'
                        if _active(self._read(namespace, peer_kind, peer), peer_kind):
                            active = True
                            break
            if not active:
                return None
            m = _get(obj, 'metadata')
            controller_uid, generation = _get(m, 'uid'), _get(m, 'generation')
            if not controller_uid or not isinstance(generation, int):
                return None
            return dict(key=f'{namespace}:{controller_uid}:{generation}', namespace=namespace,
                        kind=kind, name=name, uid=controller_uid, generation=generation,
                        longhorn=longhorn, member=member, availability=_availability(obj, kind))
        except Exception:
            return None

    def _health(self, obj, kind):
        s, m = _get(obj, 'status'), _get(obj, 'metadata')
        if not s or _get(s, 'observed_generation') is None:
            return 'unknown', 'Controller status unavailable'
        for c in (_get(s, 'conditions', []) or []):
            if (_get(c, 'type'), _get(c, 'status')) in {('Progressing', 'False'), ('ReplicaFailure', 'True')}:
                return 'critical', 'Controller reports a failed rollout'
        if _get(s, 'observed_generation') < _get(m, 'generation', 0):
            return 'unknown', 'Controller has not observed its generation'
        ready, desired, updated = _counts(obj, kind)
        if desired is None or desired <= 0:
            return 'unknown', 'Availability evidence incomplete'
        if ready < desired:
            return 'critical', AVAILABILITY_LOSS
        if kind == 'Deployment' and (_get(s, 'replicas') or 0) > updated:
            return 'progressing', 'Old Deployment replicas remain'
        if updated < desired or _active(obj, kind):
            return 'progressing', 'Controller rollout is progressing'
        return 'healthy', 'Controller rollout is healthy'

    def _observe(self, namespace, kind, name, deadline):
        try:
            if time.monotonic() >= deadline:
                return None, ('unknown', 'Kubernetes read budget exhausted')
            obj = self._read(namespace, kind, name)
            state, reason = self._health(obj, kind)
            return obj, (state, f"{name} ({reason})" if state == "critical" else reason)
        except ApiException as error:
            if error.status == 404:
                return None, ('critical', f"Rollout component {name} is missing")
            return None, ('unknown', 'Kubernetes observation unavailable')
        except Exception:
            return None, ('unknown', 'Kubernetes observation unavailable')

    def _inventory(self, namespace, resource, results, deadline):
        try:
            if time.monotonic() >= deadline:
                results.append(('unknown', 'Kubernetes read budget exhausted'))
                return []
            if self._custom is None:
                self._custom = self._client(client.CustomObjectsApi)
            response = self._custom.list_namespaced_custom_object(
                'longhorn.io', 'v1beta2', namespace, resource, limit=200, _request_timeout=_TIMEOUT)
            items = response.get('items')
            if response.get('metadata', {}).get('continue') or not isinstance(items, list):
                results.append(('unknown', 'Storage inventory incomplete'))
            return items if isinstance(items, list) else []
        except Exception:
            results.append(('unknown', 'Storage inventory unavailable'))
            return []

    def _registrations(self, desired, results, deadline):
        try:
            if time.monotonic() >= deadline:
                results.append(('unknown', 'Kubernetes read budget exhausted'))
                return
            if self._storage is None:
                self._storage = self._client(client.StorageV1Api)
            nodes = self._storage.list_csi_node(limit=200, _request_timeout=_TIMEOUT)
            metadata = _get(nodes, 'metadata')
            continuation = metadata.get('continue') if isinstance(metadata, dict) else _get(metadata, '_continue')
            items = _get(nodes, 'items')
            if metadata is None or continuation or not isinstance(items, list) or not isinstance(desired, int) or desired <= 0:
                results.append(('unknown', 'CSI registration inventory incomplete'))
                return
            registered = set()
            for node in items:
                name = _get(_get(node, 'metadata'), 'name')
                drivers = _get(_get(node, 'spec'), 'drivers')
                if not name or not isinstance(drivers, list):
                    results.append(('unknown', 'CSI registration inventory incomplete'))
                    return
                if any(_get(driver, 'name') == 'driver.longhorn.io' for driver in drivers):
                    registered.add(name)
            if len(registered) < desired:
                results.append(('critical', f'Longhorn CSI registrations below target ({len(registered)}/{desired})'))
        except Exception:
            results.append(('unknown', 'CSI registration inventory unavailable'))

    def inspect(self, context, members):
        deadline = time.monotonic() + 8
        namespace, kind, name = context['namespace'], context['kind'], context['name']
        obj, result = self._observe(namespace, kind, name, deadline)
        results = [result]
        if context.get('longhorn'):
            names = set(members) | _CSI | {'longhorn-manager'}
            if not names <= _CSI | {'longhorn-manager', _DRIVER_DEPLOYER}:
                results.append(('unknown', 'Unrecognized storage component'))
            plugin_desired = None
            for member in sorted(names & (_CSI | {_DRIVER_DEPLOYER})):
                k = 'DaemonSet' if member == 'longhorn-csi-plugin' else 'Deployment'
                component, health = self._observe(namespace, k, member, deadline)
                results.append(health)
                if member == 'longhorn-csi-plugin':
                    plugin_desired = _get(_get(component, 'status'), 'desired_number_scheduled')
            volumes = self._inventory(namespace, 'volumes', results, deadline)
            # Keep volume faults even when the separate engine read fails.
            for volume in volumes:
                if volume.get('status', {}).get('robustness') in {'degraded', 'faulted'}:
                    volume_name = volume.get('metadata', {}).get('name', 'unknown')
                    robustness = volume['status']['robustness']
                    results.append(('critical', f"Storage volume {volume_name} is {robustness}"))
            engines = self._inventory(namespace, 'engines', results, deadline)
            if not volumes:
                results.append(('unknown', 'Volume health evidence unavailable'))
            for volume in volumes:
                status, spec = volume.get('status', {}), volume.get('spec', {})
                robustness, state = status.get('robustness'), status.get('state')
                if state == 'attached':
                    volume_name = volume.get('metadata', {}).get('name')
                    active_engines = [e for e in engines
                                      if e.get('spec', {}).get('volumeName') == volume_name
                                      and e.get('spec', {}).get('active') is True]
                    engine_status = active_engines[0].get('status', {}) if len(active_engines) == 1 else {}
                    if engine_status.get('currentState') in {'error', 'stopped'}:
                        results.append(('critical', f'Storage engine for {volume_name} is unavailable'))
                    if engine_status.get('currentState') != 'running':
                        results.append(('unknown', 'Storage engine health unconfirmed'))
                    modes = engine_status.get('replicaModeMap')
                    replicas = spec.get('numberOfReplicas')
                    if not isinstance(modes, dict) or not isinstance(replicas, int) or replicas <= 0:
                        results.append(('unknown', 'Replica health evidence incomplete'))
                    elif sum(v == 'RW' for v in modes.values()) < replicas:
                        results.append(('critical', f'Storage volume {volume_name} has insufficient healthy replicas'))
                    if robustness != 'healthy':
                        results.append(('unknown', 'Attached volume health unconfirmed'))
                elif (state == 'detached' and robustness in {'healthy', 'unknown'}
                      and spec.get('nodeID') == '' and not status.get('currentNodeID')
                      and not status.get('remountRequestedAt') and not status.get('restoreRequired')
                      and not status.get('restoreInitiated') and not status.get('error')
                      and not spec.get('fromBackup')):
                    pass  # Idle volumes have no active replica requirement.
                else:
                    results.append(('unknown', 'Storage volume health unconfirmed'))
            self._registrations(plugin_desired, results, deadline)
        m = _get(obj, 'metadata')
        identity_changed = obj is not None and (_get(m, 'uid') != context['uid'] or
                            _get(m, 'generation') != context['generation'])
        availability = None if identity_changed else _availability(obj, kind)
        critical = sorted({r[1] for r in results if r[0] == 'critical'})
        if critical:
            return 'critical', '. '.join(critical), availability
        if identity_changed and any(r[0] != 'healthy' for r in results):
            return 'unknown', 'Controller identity changed. Current health unconfirmed', None
        for state in ('unknown', 'progressing'):
            match = next((r for r in results if r[0] == state), None)
            if match:
                return state, match[1], availability
        return 'healthy', 'All affected components are healthy', availability
