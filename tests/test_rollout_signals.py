from unittest.mock import Mock

from rollout_signals import RolloutSignals


def controller(kind='Deployment', **status):
    return {'metadata': {'uid': 'controller', 'generation': 2}, 'spec': {'replicas': 2},
            'status': {'observedGeneration': 2, 'availableReplicas': 2, 'updatedReplicas': 2, **status}}


def pod(owner_kind='ReplicaSet', owner_name='web-rs'):
    return {'metadata': {'namespace': 'apps', 'name': 'web-123', 'uid': 'pod',
                         'ownerReferences': [{'kind': owner_kind, 'name': owner_name, 'uid': 'rs', 'controller': True}]}}


def signals():
    apps = Mock()
    apps.read_namespaced_replica_set.return_value = {
        'metadata': {'uid': 'rs', 'ownerReferences': [
            {'kind': 'Deployment', 'name': 'web', 'uid': 'controller', 'controller': True}]}}
    apps.read_namespaced_deployment.return_value = controller(updatedReplicas=1)
    storage = Mock()
    storage.list_csi_node.return_value = {'metadata': {}, 'items': [
        {'metadata': {'name': f'node-{i}'}, 'spec': {'drivers': [{'name': 'driver.longhorn.io'}]}}
        for i in range(2)]}
    return RolloutSignals(apps=apps, storage=storage), apps


def test_deployment_identity_and_recovery():
    signal, apps = signals()
    ctx = signal.identify('apps', 'web-123', 'pod', pod())
    assert ctx['key'] == 'apps:controller:2'
    assert ctx['member'] == 'web'
    assert ctx['availability'] == {'ready': 2, 'desired': 2}
    assert signal.inspect(ctx, ['web'])[0] == 'progressing'
    apps.read_namespaced_deployment.return_value = controller()
    assert signal.inspect(ctx, ['web'])[0] == 'healthy'
    apps.read_namespaced_deployment.assert_called_with('web', 'apps', _request_timeout=(1, 2))


def test_unknown_owner_uid_and_ordinary_crash_are_not_rollouts():
    signal, apps = signals()
    assert signal.identify('apps', 'web-123', 'other', pod()) is None
    apps.read_namespaced_deployment.return_value = controller(availableReplicas=0)
    assert signal.identify('apps', 'web-123', 'pod', pod()) is None
    p = pod('Job', 'backup')
    assert signal.identify('apps', 'web-123', 'pod', p) is None


def test_failed_rollout_and_loss_of_availability_are_critical():
    signal, apps = signals()
    ctx = signal.identify('apps', 'web-123', 'pod', pod())
    apps.read_namespaced_deployment.return_value = controller(availableReplicas=1)
    assert signal.inspect(ctx, ['web'])[0] == 'critical'
    apps.read_namespaced_deployment.return_value = controller(conditions=[{
        'type': 'Progressing', 'status': 'False', 'reason': 'ProgressDeadlineExceeded'}])
    assert signal.inspect(ctx, ['web'])[0] == 'critical'


def test_api_errors_and_identity_changes_are_unknown():
    signal, apps = signals()
    ctx = signal.identify('apps', 'web-123', 'pod', pod())
    apps.read_namespaced_deployment.return_value['metadata']['generation'] = 3
    assert signal.inspect(ctx, ['web'])[0] == 'unknown'
    assert signal.inspect(ctx, ['web'])[2] is None
    apps.read_namespaced_deployment.side_effect = RuntimeError('private API response')
    assert signal.identify('apps', 'web-123', 'pod', pod()) is None
    assert signal.inspect(ctx, ['web']) == ('unknown', 'Kubernetes observation unavailable', None)


def test_daemonset_and_statefulset_identity():
    signal, apps = signals()
    ds = controller('DaemonSet', desiredNumberScheduled=2, updatedNumberScheduled=1, numberAvailable=2)
    ds['metadata']['uid'] = 'rs'
    apps.read_namespaced_daemon_set.return_value = ds
    ds['status']['numberAvailable'] = 1
    ctx = signal.identify('apps', 'web-123', 'pod', pod('DaemonSet', 'web'))
    assert ctx['kind'] == 'DaemonSet'
    assert signal.inspect(ctx, ['web'])[2] == {'ready': 1, 'desired': 2}
    ss = controller('StatefulSet', currentRevision='old', updateRevision='new', readyReplicas=2)
    ss['metadata']['uid'] = 'rs'
    apps.read_namespaced_stateful_set.return_value = ss
    ctx = signal.identify('apps', 'web-123', 'pod', pod('StatefulSet', 'web'))
    assert ctx['kind'] == 'StatefulSet'
    ss['status']['readyReplicas'] = 0
    assert signal.inspect(ctx, ['web'])[2] == {'ready': 0, 'desired': 2}


def test_longhorn_checks_family_and_degraded_volumes():
    signal, apps = signals()
    custom = Mock()
    signal._custom = custom
    manager = controller('DaemonSet', desiredNumberScheduled=2, updatedNumberScheduled=1, numberAvailable=2)
    manager['metadata']['uid'] = 'rs'
    apps.read_namespaced_daemon_set.return_value = manager
    p = pod('DaemonSet', 'longhorn-manager')
    p['metadata']['namespace'] = 'longhorn-system'
    ctx = signal.identify('longhorn-system', 'web-123', 'pod', p)
    assert ctx['longhorn'] is True
    apps.read_namespaced_daemon_set.return_value = controller(
        'DaemonSet', desiredNumberScheduled=2, updatedNumberScheduled=2, numberAvailable=2)
    apps.read_namespaced_daemon_set.return_value['metadata']['uid'] = 'rs'
    apps.read_namespaced_deployment.return_value = controller()
    volume = {'metadata': {'name': 'data'}, 'spec': {'numberOfReplicas': 2, 'nodeID': ''},
              'status': {'state': 'attached', 'robustness': 'degraded'}}
    engine = {'spec': {'volumeName': 'data', 'active': True},
              'status': {'currentState': 'running', 'replicaModeMap': {'a': 'RW', 'b': 'RW'}}}
    custom.list_namespaced_custom_object.side_effect = lambda *args, **kwargs: {
        'items': [volume] if args[3] == 'volumes' else [engine]}
    assert signal.inspect(ctx, ['longhorn-manager'])[0] == 'critical'
    volume['status']['robustness'] = 'healthy'
    assert signal.inspect(ctx, ['longhorn-manager'])[0] == 'healthy'
    engine['status']['replicaModeMap']['b'] = 'ERR'
    assert signal.inspect(ctx, ['longhorn-manager'])[0] == 'critical'
    volume['status'] = {'state': 'detached', 'robustness': 'healthy'}
    assert signal.inspect(ctx, ['longhorn-manager'])[0] == 'healthy'
    custom.list_namespaced_custom_object.side_effect = None
    custom.list_namespaced_custom_object.return_value = {'metadata': {'continue': 'next'}, 'items': [volume]}
    assert signal.inspect(ctx, ['longhorn-manager'])[0] == 'unknown'


def test_replacement_requires_fresh_health_then_allows_recovery():
    signal, apps = signals()
    ctx = signal.identify('apps', 'web-123', 'pod', pod())
    replacement = controller()
    replacement['metadata'] = {'uid': 'replacement', 'generation': 3}
    apps.read_namespaced_deployment.return_value = replacement
    assert signal.inspect(ctx, ['web'])[0] == 'unknown'
    replacement['status']['observedGeneration'] = 3
    assert signal.inspect(ctx, ['web'])[0] == 'healthy'


def test_longhorn_peer_proves_rollout_after_manager_completes():
    signal, apps = signals()
    manager = controller('DaemonSet', desiredNumberScheduled=2, updatedNumberScheduled=2, numberAvailable=1)
    manager['metadata']['uid'] = 'rs'
    apps.read_namespaced_daemon_set.return_value = manager
    p = pod('DaemonSet', 'longhorn-manager')
    p['metadata']['namespace'] = 'longhorn-system'
    apps.read_namespaced_deployment.return_value = controller(updatedReplicas=1)
    assert signal.identify('longhorn-system', 'web-123', 'pod', p)['longhorn']
    apps.read_namespaced_deployment.return_value = controller()
    assert signal.identify('longhorn-system', 'web-123', 'pod', p) is None


def longhorn_setup():
    signal, apps = signals()
    manager = controller('DaemonSet', desiredNumberScheduled=2, updatedNumberScheduled=1, numberAvailable=2)
    manager['metadata']['uid'] = 'rs'
    apps.read_namespaced_daemon_set.return_value = manager
    p = pod('DaemonSet', 'longhorn-manager')
    p['metadata']['namespace'] = 'longhorn-system'
    ctx = signal.identify('longhorn-system', 'web-123', 'pod', p)
    signal._custom = Mock()
    return signal, apps, ctx


def test_controller_loss_survives_subsequent_read_errors():
    signal, apps, ctx = longhorn_setup()
    apps.read_namespaced_daemon_set.return_value['status']['numberAvailable'] = 0
    apps.read_namespaced_deployment.side_effect = RuntimeError('read unavailable')
    signal._custom.list_namespaced_custom_object.side_effect = RuntimeError('read unavailable')
    state, reason, _ = signal.inspect(ctx, ['longhorn-manager'])
    assert state == 'critical'
    assert 'availability below desired' in reason


def test_degraded_volume_survives_engine_read_error():
    signal, apps, ctx = longhorn_setup()
    def inventory(*args, **kwargs):
        if args[3] == 'engines':
            raise RuntimeError('read unavailable')
        return {'items': [{'status': {'state': 'attached', 'robustness': 'degraded'}}]}
    signal._custom.list_namespaced_custom_object.side_effect = inventory
    assert signal.inspect(ctx, ['longhorn-manager'])[0] == 'critical'


def test_real_kubernetes_optional_replica_counts_and_old_replicas():
    from kubernetes import client
    signal, apps = signals()
    deployment = client.V1Deployment(
        metadata=client.V1ObjectMeta(uid='controller', generation=2),
        spec=client.V1DeploymentSpec(selector=client.V1LabelSelector(),
            template=client.V1PodTemplateSpec(), replicas=2),
        status=client.V1DeploymentStatus(observed_generation=2, replicas=2))
    assert signal._health(deployment, 'Deployment')[0] == 'critical'
    apps.read_namespaced_deployment.return_value = deployment
    assert signal.identify('apps', 'web-123', 'pod', pod())
    deployment.status.updated_replicas = 2
    deployment.status.available_replicas = 2
    deployment.status.replicas = 3
    assert signal._health(deployment, 'Deployment')[0] == 'progressing'
    deployment.status.replicas = 2
    assert signal._health(deployment, 'Deployment')[0] == 'healthy'


def test_missing_csi_component_is_critical_but_other_read_errors_unknown():
    from kubernetes.client.exceptions import ApiException
    signal, apps, ctx = longhorn_setup()
    apps.read_namespaced_deployment.side_effect = ApiException(status=404)
    assert signal.inspect(ctx, ['longhorn-driver-deployer'])[0] == 'critical'
    apps.read_namespaced_deployment.side_effect = ApiException(status=403)
    assert signal.inspect(ctx, ['longhorn-driver-deployer'])[0] == 'unknown'


def test_generation_lag_alone_does_not_prove_rollout():
    signal, apps = signals()
    apps.read_namespaced_deployment.return_value = controller(observedGeneration=1)
    assert signal.identify('apps', 'web-123', 'pod', pod()) is None


def test_dedicated_api_client_disables_retries(monkeypatch):
    from kubernetes import client
    monkeypatch.setattr('rollout_signals.k8s_client.init_client', lambda: None)
    signal = RolloutSignals()
    api = signal._client(client.AppsV1Api)
    assert api.api_client.configuration.retries == 0
    api.api_client.close()


def test_inspect_read_budget_prevents_more_api_reads(monkeypatch):
    signal, apps, ctx = longhorn_setup()
    calls = iter([0, 0, 9, 9, 9, 9, 9, 9, 9])
    monkeypatch.setattr('rollout_signals.time.monotonic', lambda: next(calls, 9))
    apps.read_namespaced_deployment.reset_mock()
    assert signal.inspect(ctx, ['longhorn-manager'])[0] == 'unknown'
    apps.read_namespaced_deployment.assert_not_called()
    signal._custom.list_namespaced_custom_object.assert_not_called()


def healthy_longhorn_with_idle_volume():
    signal, apps, ctx = longhorn_setup()
    apps.read_namespaced_daemon_set.return_value['status']['updatedNumberScheduled'] = 2
    apps.read_namespaced_deployment.return_value = controller()
    volume = {'metadata': {'name': 'idle'}, 'spec': {'nodeID': ''},
              'status': {'state': 'detached', 'robustness': 'unknown', 'currentNodeID': ''}}
    signal._custom.list_namespaced_custom_object.side_effect = lambda *args, **kwargs: {
        'metadata': {}, 'items': [volume] if args[3] == 'volumes' else []}
    return signal, ctx, volume


def test_csi_registration_loss_and_recovery():
    from kubernetes import client
    assert hasattr(client.StorageV1Api, 'list_csi_node')
    signal, ctx, _ = healthy_longhorn_with_idle_volume()
    inventory = signal._storage.list_csi_node.return_value
    assert signal.inspect(ctx, ['longhorn-manager'])[0] == 'healthy'
    inventory['items'][1]['spec']['drivers'] = []
    state, reason, _ = signal.inspect(ctx, ['longhorn-manager'])
    assert state == 'critical' and 'registration' in reason
    inventory['items'][1]['spec']['drivers'] = [{'name': 'driver.longhorn.io'}]
    assert signal.inspect(ctx, ['longhorn-manager'])[0] == 'healthy'
    inventory['metadata']['continue'] = 'next-page'
    assert signal.inspect(ctx, ['longhorn-manager'])[0] == 'unknown'
    signal._storage.list_csi_node.side_effect = RuntimeError('API unavailable')
    assert signal.inspect(ctx, ['longhorn-manager'])[0] == 'unknown'


def test_idle_unknown_robustness_needs_explicit_safe_detached_state():
    signal, ctx, volume = healthy_longhorn_with_idle_volume()
    assert signal.inspect(ctx, ['longhorn-manager'])[0] == 'healthy'
    for field, value in [('currentNodeID', 'node-1'), ('remountRequestedAt', 'requested'),
                         ('restoreRequired', True), ('error', 'failure')]:
        original = volume['status'].get(field)
        volume['status'][field] = value
        assert signal.inspect(ctx, ['longhorn-manager'])[0] == 'unknown'
        volume['status'][field] = original
    volume['status']['robustness'] = 'degraded'
    assert signal.inspect(ctx, ['longhorn-manager'])[0] == 'critical'
    volume['status']['robustness'] = 'faulted'
    assert signal.inspect(ctx, ['longhorn-manager'])[0] == 'critical'
    volume['status']['robustness'] = 'unknown'
    del volume['spec']['nodeID']
    assert signal.inspect(ctx, ['longhorn-manager'])[0] == 'unknown'
