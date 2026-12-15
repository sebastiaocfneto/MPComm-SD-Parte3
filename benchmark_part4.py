"""Compare the Part 3 agreement with the Part 4 primary sequencer, on real UDP/RPC processes."""
import argparse
import csv
import json
from datetime import datetime, timezone
from pathlib import Path
from statistics import mean
import tempfile

from run_ticketing import execute
from ticketing.scenarios import scenario, command, SEATS


def theoretical(mode, n, m, primary_commands):
    if mode == 'total':
        return 2*(m + m*n + 2*n)*(n-1)
    return 2*((m-primary_commands)+(m+2)*(n-1))


def benchmark(output, repetitions, scales, workload='conflict'):
    output = Path(output)
    if output.exists() and any(output.iterdir()):
        raise ValueError(f'Output directory not empty: {output}')
    raw = output/'relatorios'; raw.mkdir(parents=True, exist_ok=True)
    records=[]
    for n in scales:
        ids=tuple(chr(65+i) for i in range(n))
        if workload == 'contenders':
            plan={'seats': SEATS,'rounds':[{p:[command(f'race-{p}','RESERVE','A1',p)] for p in ids}]}
        else:
            plan=scenario('conflict')
            for p in ids:
                plan['rounds'][0].setdefault(p,[])
        m=sum(len(x) for x in plan['rounds'][0].values())
        primary_commands=len(plan['rounds'][0][min(ids)])
        for loss,data,ack in [('sem_perdas',0,0),('com_perdas',1,3)]:
            for rep in range(1,repetitions+1):
                pair={}
                # Alternate mode order to avoid systematically favoring one.
                modes=('total','sequencer') if rep%2 else ('sequencer','total')
                for mode in modes:
                    name=f'n{n}_{loss}_{rep:02d}_{mode}'
                    print(f'\n=== {name} ===',flush=True)
                    with tempfile.TemporaryDirectory() as td:
                        r=execute(plan,output_dir=Path(td)/'run',peer_ids=ids,
                                  drop_data_every=data,drop_ack_every=ack,mode=mode)
                    if not all(r[k] for k in ('all_fifo_valid','all_complete','all_states_equal',
                        'all_orders_equal','all_histories_equal','all_results_equal')):
                        raise RuntimeError(f'Failed invariants: {name}')
                    for result in r['round_results']:
                        if not result['payloads_equal'] or not result['keys_equal']:
                            raise RuntimeError(f'Payload or ordered key mismatch: {name}')
                        for log in result['logs'].values():
                            if sum(x['result']['status']=='ACCEPTED' for x in log)!=1:
                                raise RuntimeError(f'Invalid number of winners: {name}')
                    baseline=theoretical(mode,n,m,primary_commands)
                    if loss=='sem_perdas' and (r['udp_datagrams']!=baseline or r['retransmissions']!=0):
                        raise RuntimeError(f'Unexpected cost without losses: {name}')
                    path=raw/f'{name}.json'
                    path.write_text(json.dumps(r,indent=2,ensure_ascii=False),encoding='utf-8')
                    record=dict(case=name,workload=workload,replicas=n,commands=m,loss=loss,repetition=rep,
                        mode=mode,fifo=r['all_fifo_valid'],complete=r['all_complete'],
                        states_equal=r['all_states_equal'],order_equal=r['all_orders_equal'],
                        histories_equal=r['all_histories_equal'],results_equal=r['all_results_equal'],
                        udp_datagrams=r['udp_datagrams'],theoretical_no_loss=baseline,
                        retransmissions=r['retransmissions'],rpc_calls=r['rpc_calls'],
                        elapsed_ms=r['elapsed_ms'],report=path.relative_to(output).as_posix())
                    records.append(record); pair[mode]=record
                    (output/'resultados.json').write_text(json.dumps(records,indent=2),encoding='utf-8')
                if pair['sequencer']['udp_datagrams']>=pair['total']['udp_datagrams']:
                    raise RuntimeError('Sequencer did not reduce UDP communication in '+name)
    groups=[]
    for n in scales:
        for loss in ('sem_perdas','com_perdas'):
            group={'replicas':n,'loss':loss}
            for mode in ('total','sequencer'):
                rows=[r for r in records if (r['replicas'],r['loss'],r['mode'])==(n,loss,mode)]
                group[mode]={'runs':len(rows),'convergent':sum(r['states_equal'] for r in rows),
                    'all_invariants':sum(all(r[k] for k in ('fifo','complete','states_equal','order_equal','histories_equal','results_equal')) for r in rows),
                    **{f'mean_{key}':round(mean(r[key] for r in rows),2) for key in ('udp_datagrams','retransmissions','rpc_calls','elapsed_ms')}}
            group['udp_reduction_percent']=round(100*(1-group['sequencer']['mean_udp_datagrams']/group['total']['mean_udp_datagrams']),2)
            groups.append(group)
    summary={'generated_utc':datetime.now(timezone.utc).isoformat(),'workload':workload,
        'repetitions_per_condition':repetitions,'total_runs':len(records),'groups':groups,
        'loss_model':{'sem_perdas':[0,0],'com_perdas':[1,3]}}
    (output/'resumo.json').write_text(json.dumps(summary,indent=2),encoding='utf-8')
    with (output/'resultados.csv').open('w',encoding='utf-8',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(records[0]));w.writeheader();w.writerows(records)
    print(json.dumps(summary,indent=2),flush=True)
    return summary


if __name__=='__main__':
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--output-dir',type=Path,required=True)
    ap.add_argument('--repetitions',type=int,default=2)
    ap.add_argument('--scales',type=int,nargs='+',default=[3,5])
    ap.add_argument('--workload',choices=['conflict','contenders'],default='conflict')
    a=ap.parse_args()
    if a.repetitions<1 or any(not 3<=n<=10 for n in a.scales) or len(set(a.scales))!=len(a.scales):
        ap.error('Use positive repetitions and distinct scales between 3 and 10')
    benchmark(a.output_dir,a.repetitions,a.scales,a.workload)
