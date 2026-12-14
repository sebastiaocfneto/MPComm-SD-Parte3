"""Paired FIFO / total-order experiments, using the real process cluster.

Exports JSON/CSV results plus full individual reports. Only the benchmark
controls the workload; no synthetic result or predetermined application order.
"""
import argparse
import csv
import json
from pathlib import Path
from statistics import mean
import tempfile
from datetime import datetime, timezone

from run_ticketing import execute
from ticketing.scenarios import scenario


def benchmark(output, repetitions, scales):
    output = Path(output)
    if output.exists() and any(output.iterdir()):
        raise ValueError(f'Output directory is not empty: {output}')
    raw = output / 'relatorios'
    raw.mkdir(parents=True, exist_ok=True)
    records = []
    for n in scales:
        ids = tuple(chr(65+i) for i in range(n))
        plan = scenario('conflict')
        for commands in plan['rounds']:
            for p in ids:
                commands.setdefault(p, [])
        for loss in ('sem_perdas','com_perdas'):
            data, ack = (0,0) if loss == 'sem_perdas' else (1,3)
            for rep in range(1,repetitions+1):
                for mode in ('fifo','total'):
                    name = f'n{n}_{loss}_{rep:02d}_{mode}'
                    print(f'\n=== {name} ===', flush=True)
                    with tempfile.TemporaryDirectory() as td:
                        r = execute(plan, output_dir=Path(td)/'run', peer_ids=ids,
                                    drop_data_every=data, drop_ack_every=ack, mode=mode)
                    if not r['all_complete'] or not r['all_fifo_valid']:
                        raise RuntimeError(f'Incomplete transport: {name}')
                    if r['all_states_equal'] != (mode == 'total'):
                        raise RuntimeError(f'Unexpected conflict behavior: {name}')
                    p = raw/f'{name}.json'
                    p.write_text(json.dumps(r,indent=2,ensure_ascii=False),encoding='utf-8')
                    records.append(dict(case=name, replicas=n, loss=loss, repetition=rep,
                        mode=mode, fifo=r['all_fifo_valid'], complete=r['all_complete'],
                        states_equal=r['all_states_equal'], order_equal=r['all_orders_equal'],
                        histories_equal=r['all_histories_equal'], results_equal=r['all_results_equal'],
                        udp_datagrams=r['udp_datagrams'], retransmissions=r['retransmissions'],
                        elapsed_ms=r['elapsed_ms'], report=str(p.relative_to(output).as_posix())))
                    # Persist progress in case the experiment is interrupted.
                    (output/'resultados.json').write_text(json.dumps(records,indent=2),encoding='utf-8')
    groups=[]
    for n in scales:
        for loss in ('sem_perdas','com_perdas'):
            for mode in ('fifo','total'):
                group=[r for r in records if (r['replicas'],r['loss'],r['mode'])==(n,loss,mode)]
                groups.append(dict(replicas=n,loss=loss,mode=mode,runs=len(group),
                    convergent=sum(r['states_equal'] for r in group),
                    equal_orders=sum(r['order_equal'] for r in group),
                    equal_histories=sum(r['histories_equal'] for r in group),
                    equal_results=sum(r['results_equal'] for r in group),
                    mean_datagrams=round(mean(r['udp_datagrams'] for r in group),2),
                    mean_retransmissions=round(mean(r['retransmissions'] for r in group),2),
                    mean_elapsed_ms=round(mean(r['elapsed_ms'] for r in group),2)))
    summary={'generated_utc':datetime.now(timezone.utc).isoformat(),
             'scenario':'conflict (two reservations for one seat)',
             'repetitions_per_condition':repetitions,'total_runs':len(records),
             'loss_model':{'sem_perdas':[0,0],'com_perdas':[1,3]},'groups':groups}
    (output/'resumo.json').write_text(json.dumps(summary,indent=2),encoding='utf-8')
    with (output/'resultados.csv').open('w',encoding='utf-8',newline='') as f:
        writer=csv.DictWriter(f,fieldnames=list(records[0]));writer.writeheader();writer.writerows(records)
    print(json.dumps(summary,indent=2),flush=True)
    return summary


if __name__=='__main__':
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--output-dir',type=Path,required=True)
    ap.add_argument('--repetitions',type=int,default=3)
    ap.add_argument('--scales',type=int,nargs='+',default=[3,5])
    a=ap.parse_args()
    if a.repetitions<1 or any(not 3<=n<=10 for n in a.scales) or len(set(a.scales))!=len(a.scales):
        ap.error('Use positive repetitions and distinct scales between 3 and 10')
    benchmark(a.output_dir,a.repetitions,a.scales)
