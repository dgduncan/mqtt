#!/usr/bin/env bash
# Run one run.py trial with slow_subscriber.py attached to mochi-cluster-1, then reconcile
# SubscriberQuotaDropped against the deliveries the slow subscriber could not take.
#   ./slow_trial.sh LABEL [loadtest args...]
set -uo pipefail
cd "$(dirname "$0")"
label=$1; shift
K=(kubectl --kubeconfig "$HOME/.kube/config" --context docker-desktop -n mochi)
"${K[@]}" port-forward pod/mochi-cluster-1 39990:1883 >/dev/null 2>&1 & pf=$!
for _ in $(seq 50); do nc -z 127.0.0.1 39990 2>/dev/null && break; sleep 0.1; done
python3 -I slow_subscriber.py 127.0.0.1 39990 'loadtest/#' > "slow-$label.jsonl" 2>&1 & slow=$!
for _ in $(seq 50); do grep -q subscribed "slow-$label.jsonl" && break; sleep 0.1; done
sleep 1
python3 -I run.py -label "$label" "$@" > "run-$label.json"
kill -INT $slow; wait $slow; kill $pf 2>/dev/null; wait $pf 2>/dev/null
python3 -I - "$label" <<'PY'
import json,sys
label=sys.argv[1]
r=json.loads(open(f'run-{label}.json').read().strip().splitlines()[-1])
slow=json.loads(open(f'slow-{label}.jsonl').read().strip().splitlines()[-1])
b=r['benchmark']; d=r['broker_deltas']
tot=lambda f: sum((v.get(f) or 0) for v in d.values())
quota=tot('SubscriberQuotaDropped'); sysq=tot('sys_inflight_dropped_quota')
slow_got=slow['qos1']+slow['qos2']
expected_drops=b['published']-slow_got
out={'label':label,'published':b['published'],'loadtest_expected':b['expected'],'loadtest_received':b['received'],
     'loadtest_missing':b['missing'],'duplicates':b['duplicates'],'slow_received':slow_got,'slow_error':slow.get('error'),
     'expected_drops':expected_drops,'SubscriberQuotaDropped':quota,'sys_quota':sysq,
     'SubscriberInflightDropped':tot('SubscriberInflightDropped'),'SubscriberMessagesDropped':tot('SubscriberMessagesDropped'),
     'forward_dropped':tot('Dropped'),'per_node_quota':{k:v.get('SubscriberQuotaDropped') for k,v in d.items()},
     'match': quota==expected_drops and b['missing']==0}
print(json.dumps(out))
with open('reconciliation.jsonl','a') as f: f.write(json.dumps(out)+'\n')
PY
