"""Generate synthetic cases and independent expected outcomes; no network access."""
import argparse, json, hashlib, random
from pathlib import Path

def build(seed=42, n=1000):
    rng=random.Random(seed)
    cases=[]
    for i in range(n):
        kind=['valid','missing','wrong_type','negative','unknown_customer'][i%5]
        payload={'event_id':f'e{i:06d}','customer_id':rng.randint(1,100),'amount_cents':rng.randint(1,100000)}
        if kind=='missing': del payload['amount_cents']
        if kind=='wrong_type': payload['amount_cents']='not-an-integer'
        if kind=='negative': payload['amount_cents']=-1
        if kind=='unknown_customer': payload['customer_id']=101
        cases.append({'case_id':f'c{i:06d}','payload':payload,'category':kind,'expected_valid':kind=='valid','expected_structural_valid':kind not in ('missing','wrong_type')})
    rng.shuffle(cases)
    return cases

def main():
    p=argparse.ArgumentParser(); p.add_argument('--out',required=True); p.add_argument('--seed',type=int,default=42); p.add_argument('--count',type=int,default=1000); a=p.parse_args()
    if a.count<5 or a.count%5: p.error('count must be a positive multiple of 5')
    out=Path(a.out); out.mkdir(parents=True,exist_ok=False)
    cases=build(a.seed,a.count)
    files={'inputs.jsonl':''.join(json.dumps({'case_id':c['case_id'],'payload':c['payload']},sort_keys=True)+'\n' for c in cases),'oracle.jsonl':''.join(json.dumps({k:v for k,v in c.items() if k!='payload'},sort_keys=True)+'\n' for c in cases)}
    for name,s in files.items(): (out/name).write_text(s,encoding='utf-8')
    (out/'fixture_manifest.json').write_text(json.dumps({'seed':a.seed,'count':a.count,'customer_domain':[1,100],'amount_cents_min':0,'sha256':{k:hashlib.sha256((out/k).read_bytes()).hexdigest() for k in files}},indent=2))
if __name__=='__main__': main()
