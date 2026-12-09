"""Score observed outcomes against predeclared oracle, without simulating the system."""
import argparse,json,hashlib
from pathlib import Path

def read(path):
    result={}
    for line in Path(path).read_text().splitlines():
        r=json.loads(line); k=r['case_id']
        if k in result: raise ValueError(f'duplicate case: {k}')
        result[k]=r
    return result

def ratio(a,b): return a/b if b else None

def score(oracle,observed):
    if set(oracle)!=set(observed): raise ValueError('missing or unexpected observation IDs')
    tp=fp=tn=fn=0; invalid=valid=exposed=published=0
    for k,o in oracle.items():
        r=observed[k]
        for field in ('detected_invalid','published_validated'):
            if type(r[field]) is not bool: raise ValueError(f'{k}: {field} must be boolean')
        bad=not o['expected_valid']; detected=r['detected_invalid']; pub=r['published_validated']
        tp+=bad and detected; fp+=not bad and detected; tn+=not bad and not detected; fn+=bad and not detected
        invalid+=bad; valid+=not bad; exposed+=bad and pub; published+=not bad and pub
    return {'tp':tp,'fp':fp,'tn':tn,'fn':fn,'precision':ratio(tp,tp+fp),'recall':ratio(tp,tp+fn),'f1':ratio(2*tp,2*tp+fp+fn),'invalid_exposure_rate':ratio(exposed,invalid),'valid_publication_rate':ratio(published,valid),'invalid_exposed':exposed,'valid_published':published,'cases':len(oracle)}

def main():
    p=argparse.ArgumentParser(); p.add_argument('--oracle',required=True); p.add_argument('--observed',required=True); p.add_argument('--out',required=True); p.add_argument('--configuration',choices=['C0','C1','C2','Q0','Q1'],required=True); p.add_argument('--run-id',required=True); p.add_argument('--interface',required=True); a=p.parse_args()
    result=score(read(a.oracle),read(a.observed)); result.update({'configuration':a.configuration,'run_id':a.run_id,'interface':a.interface,'input_hashes':{k:hashlib.sha256(Path(v).read_bytes()).hexdigest() for k,v in [('oracle',a.oracle),('observed',a.observed)]},'scope':'scores supplied observations; does not authenticate live execution'})
    with open(a.out,'x') as f: json.dump(result,f,indent=2)
if __name__=='__main__': main()
