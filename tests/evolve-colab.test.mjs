import { execFileSync } from 'node:child_process';
import test from 'node:test';

const setup = String.raw`
import hashlib, json, os, runpy, subprocess, tempfile, time, zipfile
from pathlib import Path
from unittest.mock import patch
transport = runpy.run_path('research-pipeline/evolve_colab.py')
run, sha = transport['run_colab'], transport['sha']
endpoint = Path('research-pipeline/evolve_endpoint.py')
temp = tempfile.TemporaryDirectory()
base = Path(temp.name)
os.environ['MONDAY_ENDPOINT_TOKEN'] = 'private-token'
calls = []
session = 'rsi-pipe-Allocated123'
fail, corrupt, gpu = None, None, 'Tesla T4'
def fake_cli(command, **options):
    assert command[:3] == ['colab', '--auth=adc', '--config']
    assert command[5] == '-s' and command[6] == session
    assert options['env'] == dict(HOME=os.environ['HOME'], PATH=os.environ['PATH'])
    assert 0 < options['timeout'] <= 240
    assert Path(command[3]).name == 'colab.json'
    state = Path(command[3]).parent / 'colab'
    info = json.loads((state/'session.json').read_bytes())
    assert command[6] == info['session']
    op = command[4]
    calls.append(op)
    assert op in ('upload', 'exec', 'download')
    remote = state / 'sandbox'
    prefix = 'monday-' + info['inputDigest']
    if fail == op:
        raise subprocess.TimeoutExpired(op, 1)
    if op == 'upload':
        assert command[8] == '/content/' + prefix + '.zip'
        remote.mkdir()
        archive = remote/(prefix+'.zip')
        raw = Path(command[7]).read_bytes()
        archive.write_bytes(raw)
        assert sha(raw) == info['inputDigest']
        with zipfile.ZipFile(archive) as z:
            assert set(z.namelist()) <= {'evolve_endpoint.py','view.json','policy.json','model.json'}
            assert z.read('evolve_endpoint.py') == endpoint.read_bytes()
            assert z.read('view.json') == (state.parent/'view.json').read_bytes()
            job = json.loads(z.read('policy.json'))
            assert job['invocationId'] == info['invocationId']
            assert 'private-token' not in str(job)
            assert 'artifactPrefix' not in job or job['artifactPrefix'] == 'model:'
            assert ('model.json' in z.namelist()) == (job['op'] != 'train')
        if corrupt == 'upload':
            archive.write_bytes(b'wrong')
    elif op == 'exec':
        import contextlib, io
        code = options['input'].decode().replace('/content/', str(remote) + '/')
        assert 'private-token' not in code
        text = io.StringIO()
        with patch.object(subprocess,'check_output',return_value=gpu), contextlib.redirect_stdout(text):
            exec(code, {})
        return subprocess.CompletedProcess(command, 0, text.getvalue().encode())
    elif op == 'download':
        assert command[7] == '/content/' + prefix + '.json'
        src = (remote/(prefix+'.json')).read_bytes()
        Path(command[8]).write_bytes(b'{}' if corrupt == 'download' else src)
    return subprocess.CompletedProcess(command, 0)

def attempt(name, model=None):
    d = base/name
    d.mkdir()
    (d/'colab.json').write_text('private-token')
    train = model is None
    split = 'train' if train else 'inner_development'
    horizon = 8 * 3600_000
    t = 0 if train else 7 * horizon
    view = dict(feature='f', split=split, rows=[
        dict(signal=v,forwardBps=100*v,availableMs=t+i*horizon,decisionMs=t+i*horizon,realizedMs=t+(i+1)*horizon)
        for i,v in enumerate([-1,0,1])])
    raw = json.dumps(view).encode()
    (d/'view.json').write_bytes(raw)
    p = dict(executionMode='async_callback', backend='colab', gpu='T4', poolRef='colab:test:T4',
        transportDigest=sha(Path('research-pipeline/evolve_colab.py').read_bytes()),
        workerDigest=sha(endpoint.read_bytes()), timeoutSeconds=180, expiresAt=time.time()+200,
        trainingStages=['supervised_return','offline_dqn'],
        feature='f', startMs=t, endMs=t+4*horizon, sealedFromMs=11*horizon, snapshotDigest=sha(raw), costUsd=0,
        op='train' if train else 'evaluate_holdout', artifactPrefix='file:///local/private-token', roundTripBps=15)
    p['input'] = dict(op=p['op'], trainingRunId='run1')
    if train:
        p['input'].update(trainingSplitName='train',hyperparameters={'learningRate':0.01},datasetSnapshotDigest=sha(raw))
    else:
        (d/'model.json').write_bytes(model)
        p['modelDigest'] = sha(model)
        p['input'].update(holdoutSplitName=split,modelArtifactDigest=sha(model),minSamples=3,holdoutSnapshotDigest=sha(raw))
    return d,p

def invoke(d,p):
    with patch.object(subprocess,'run',side_effect=fake_cli):
        return run(d,p,'invocation-'+d.name,session)
def refused(d,p):
    try:
        invoke(d,p)
    except (ValueError,FileExistsError,subprocess.TimeoutExpired):
        return
    raise AssertionError('expected rejection')
`;

function scenario(body) {
  execFileSync('python3', ['-I', '-B', '-c', setup + body], { stdio: 'pipe' });
}

test('Colab runs the pinned worker with only the allowed view and optional frozen model', () => {
  scenario(`
d,p = attempt('training')
result,model = invoke(d,p)
assert result['artifactDigest'] == sha(model) and result['metrics']['sampleCount'] == 3
assert result['artifactUri'] == p['artifactPrefix']+'/'+sha(model)
assert json.loads(model)['kind'] == 'dlrl_dqn_v1'
assert json.loads(model)['learningRate'] == p['input']['hyperparameters']['learningRate']
assert not (d/'colab/stopped').exists()
assert (d/'colab.json').read_text() == 'private-token'
refused(d,p)
assert calls == ['upload','exec','download']
d,p = attempt('development',model)
evaluation,no_model = invoke(d,p)
assert no_model is None and evaluation['sampleCount']==3
assert evaluation['metrics'] == dict(meanNetBps=170/3,executedCount=2,safetyScore=1)
assert calls == ['upload','exec','download'] * 2
`);
});

test('independent training and scoring replay through the pinned worker with no workflow identifiers', () => {
  scenario(`
worker = runpy.run_path(str(endpoint))
for stages in [['supervised_return'], ['offline_dqn'], ['supervised_return','offline_dqn']]:
    name = '-'.join(stages)
    d,p = attempt(name)
    p['trainingStages'] = stages
    result, model = invoke(d,p)
    assert json.loads(model)['trainingStages'] == stages
    assert (result,model) == worker['fit'](worker['load_rows'](d,p),p)
    d,p = attempt(name+'-development', model)
    p['trainingStages'] = stages
    assert invoke(d,p) == worker['score'](d,worker['load_rows'](d,p),p)
`);
});

test('each adapter runs only the selected optimizers and only DQN needs Bellman transitions', () => {
  scenario(`
worker = runpy.run_path(str(endpoint))
fit = worker['fit']
d,p = attempt('training')
rows = worker['load_rows'](d,p)
detached = [rows[0],rows[2]]
for stages, schedule in [
    (['supervised_return'], [(1,24)]),
    (['offline_dqn'], [(3,3)]*8),
    (['supervised_return','offline_dqn'], [(1,24)] + [(3,3)]*8),
]:
    p['trainingStages'] = stages
    observed = []
    def record(layers, signals, targets, rate, epochs):
        observed.append((len(targets[0]),epochs))
        worker['optimize'](layers,signals,targets,rate,epochs)
    with patch.dict(fit.__globals__,optimize=record):
        fit(rows,p)
    assert observed == schedule
    if 'offline_dqn' not in stages:
        fit(detached,p)
        continue
    try:
        fit(detached,p)
    except ValueError:
        continue
    raise AssertionError('expected rejection for disconnected transitions')
`);
});

test('unknown, missing, duplicate, reversed and substituted training stages fail before upload', () => {
  scenario(`
for i, stages in enumerate([None, [], 'offline_dqn', ['unknown'], [{}], ['offline_dqn','offline_dqn'],
                            ['offline_dqn','supervised_return'], ['behavior_cloning']]):
    d,p = attempt('invalid'+str(i))
    p['trainingStages'] = stages
    refused(d,p)
d,p = attempt('missing')
del p['trainingStages']
refused(d,p)
assert not calls
d,p = attempt('train')
result,model = invoke(d,p)
calls.clear()
d,p = attempt('score',model)
p['trainingStages'] = ['offline_dqn']
refused(d,p)
assert not calls
worker = runpy.run_path(str(endpoint))
try:
    worker['score'](d,worker['load_rows'](d,p),p)
except ValueError:
    pass
else:
    raise AssertionError('accepted a model fitted by a different adapter')
`);
});

test('Colab verifies the trained model even when a changed payload has valid transfer digests', () => {
  scenario(`
d,p = attempt('training')
result,model = invoke(d,p)
for key,value in [('trainingStages',['supervised_return']),('learningRate',0.02),('kind','ridge'),('feature','other'),('trainingRunId','other'),
                  ('horizonMs',3600_000),('trainingSnapshot',sha(b'other')),('trainingEndMs',p['endMs']+1),('layers',[])]:
    changed = json.loads(model)
    changed[key] = value
    if key == 'trainingStages':
        changed['kind'] = 'supervised_return_v1'  # Valid recipe, wrong admission.
    encoded = json.dumps(changed)
    claimed = dict(result,artifactDigest=sha(encoded.encode()))
    raw = json.dumps(dict(inputDigest='input',model=encoded,result=claimed)).encode()
    try:
        transport['verify'](raw,b'MONDAY_RESULT_'+sha(raw).encode(),'input',p,3,8*3600_000)
    except ValueError:
        continue
    raise AssertionError('expected rejection: '+key)
`);
});

test('development readback rejects malformed safety metrics even with a matching transfer digest', () => {
  scenario(`
d,p = attempt('development',b'model')
def verify(metrics):
    result = dict(modelArtifactDigest=p['modelDigest'],holdoutSnapshotDigest=p['snapshotDigest'],
                  evalCostUsd=0,sampleCount=3,metrics=metrics)
    raw = json.dumps(dict(inputDigest='input',model=None,result=result)).encode()
    return transport['verify'](raw,b'MONDAY_RESULT_'+sha(raw).encode(),'input',p,3,8*3600_000)
valid = dict(meanNetBps=-2,executedCount=2,safetyScore=0.5)
assert verify(valid)[0]['metrics'] == valid
assert verify(dict(meanNetBps=0,executedCount=0,safetyScore=0))[0]['metrics']['executedCount'] == 0
for invalid in [dict(meanNetBps=1), dict(valid,executedCount=-1), dict(valid,executedCount=4),
                dict(valid,executedCount=True), dict(valid,safetyScore=True), dict(valid,safetyScore=0.25),
                dict(valid,safetyScore=-1),dict(valid,safetyScore=2),dict(valid,safetyScore=float('nan')),
                dict(meanNetBps=0,executedCount=0,safetyScore=1),dict(meanNetBps=1,executedCount=0,safetyScore=0)]:
    try:
        verify(invalid)
    except ValueError:
        continue
    raise AssertionError('expected rejection')
`);
});

test('Colab refuses wrong code, snapshot, resources and split before upload', () => {
  scenario(`
for k,v in [('workerDigest','other'),('transportDigest','other'),('snapshotDigest','other'),
            ('gpu','A100'),('poolRef','other'),('backend','other'),('executionMode','sync'),
            ('expiresAt',time.time()+60),('timeoutSeconds',3601),('sealedFromMs',100)]:
    d,p = attempt(k)
    p[k] = v
    refused(d,p)
d,p = attempt('sealed')
p['input']['trainingSplitName']='sealed_holdout'
refused(d,p)
assert not calls
`);
});

test('Colab needs a verified session name and the allocator configuration', () => {
  scenario(`
for i,session in enumerate(['', None, '--gpu', 'bad/name', 'bad name', 'a'*129]):
    refused(*attempt('bad'+str(i)))
session = 'valid'
d,p = attempt('config')
(d/'colab.json').unlink()
refused(d,p)
(d/'colab.json').symlink_to(d/'view.json')
refused(d,p)
assert not calls
`);
});

test('Changed transfers and unexpected runtime fail without releasing the owned lease', () => {
  scenario(`
for corrupt in ['upload','download']:
    calls.clear()
    d,p = attempt(corrupt)
    refused(d,p)
    assert calls[-1] == ('exec' if corrupt == 'upload' else 'download')
    assert not (d/'colab/stopped').exists()
corrupt = None
gpu = 'Other'
refused(*attempt('device'))
assert calls[-1] == 'exec'
`);
});

test('Ambiguous Colab responses retain the allocated session and cannot repeat dispatch', () => {
  scenario(`
for fail in ['upload','exec','download']:
    calls.clear()
    d,p = attempt(fail)
    refused(d,p)
    assert calls[-1] == fail
    receipt = (d/'colab/session.json').read_bytes()
    assert json.loads(receipt)['session'] == session
    assert not (d/'colab/stopped').exists()
    refused(d,p)
    assert (d/'colab/session.json').read_bytes() == receipt
    assert calls.count('upload') == 1 and calls.count(fail) == 1
`);
});
