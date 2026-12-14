"""Total-order agreement unit tests and real SQLite/UDP/RPC integration tests."""
import tempfile
import unittest
import uuid
from pathlib import Path
from xmlrpc.client import Fault

from run_ticketing import TicketCluster, execute
from ticketing.scenarios import scenario, command, SEATS
from ticketing.store import TicketStore
from ticketing.total_order import ProposalRound


class AgreementTests(unittest.TestCase):
    def setUp(self):
        counts = {'A': 2, 'B': 1, 'C': 0}
        self.commands = {('A', 0): command('r1', 'RESERVE', 'A1', 'Ana'),
                         ('A', 1): command('r2', 'CANCEL', 'A1', 'Ana'),
                         ('B', 0): command('r3', 'RESERVE', 'A1', 'Bruno')}
        self.books = {p: ProposalRound(p, counts) for p in counts}
        orders = [list(self.commands), [('B',0), ('A',0), ('A',1)],
                  [('A',0), ('B',0), ('A',1)]]
        for book, order in zip(self.books.values(), orders):
            for sender, seq in order:
                book.accept_command(sender, seq, self.commands[sender, seq])

    def exchange(self):
        proposals = {p: b.outbound_proposals() for p, b in self.books.items()}
        for i, book in enumerate(self.books.values()):
            peers = list(proposals)
            for p in peers[i:] + peers[:i]:
                for seq, payload in enumerate(proposals[p]):
                    book.accept_proposal(p, seq, payload)

    def test_agreement_with_different_arrival_orders(self):
        self.exchange()
        orders = [b.agreed_order() for b in self.books.values()]
        self.assertTrue(all(o == orders[0] for o in orders))
        self.assertEqual([0,1], [r['seq'] for r in orders[0] if r['sender']=='A'])
        self.assertEqual(3, len({tuple(r['order_key']) for r in orders[0]}))

    def test_incomplete_agreement_rejected(self):
        with self.assertRaises(RuntimeError):
            self.books['A'].agreed_order()
        with self.assertRaises(RuntimeError):
            ProposalRound('A', {'A':1}).outbound_proposals()

    def test_invalid_proposals_rejected(self):
        payload = self.books['B'].outbound_proposals()[0]
        for invalid in (dict(payload, command_id='wrong'), dict(payload, clock=2),
                        dict(payload, origin='Z')):
            with self.assertRaises(ValueError):
                self.books['A'].accept_proposal('B', 0, invalid)

    def test_non_fifo_proposals_rejected(self):
        self.exchange()
        table = self.books['A'].proposals['B']
        table['A',0], table['A',1] = table['A',1], table['A',0]
        with self.assertRaises(ValueError):
            self.books['A'].agreed_order()

    def test_local_batch_rolls_back(self):
        with tempfile.TemporaryDirectory() as td:
            store = TicketStore(Path(td)/'a.sqlite3', SEATS)
            try:
                valid = {'sender':'A','seq':0,'command':self.commands['A',0]}
                invalid = {'sender':'A','seq':1,'command':dict(self.commands['A',1], op='BAD')}
                with self.assertRaises(ValueError):
                    store.apply_batch([valid, invalid])
                self.assertEqual([], store.history())
                self.assertIsNone(store.snapshot()[0]['holder'])
            finally:
                store.close()


class TotalOrderIntegration(unittest.TestCase):
    def run_plan(self, plan, peers=('A','B','C'), loss=(1,3)):
        with tempfile.TemporaryDirectory() as td:
            report = execute(plan, output_dir=Path(td)/'total', peer_ids=peers,
                             drop_data_every=loss[0], drop_ack_every=loss[1], mode='total')
        for key in ('all_fifo_valid','all_complete','all_states_equal','all_orders_equal',
                    'all_histories_equal','all_results_equal'):
            self.assertTrue(report[key], key)
        return report

    def test_conflict_one_winner_under_losses(self):
        r = self.run_plan(scenario('conflict'))
        self.assertGreater(r['retransmissions'], 0)
        for log in r['round_results'][0]['logs'].values():
            self.assertEqual(['ACCEPTED','REJECTED'], [x['result']['status'] for x in log])
        self.assertTrue(r['round_results'][0]['keys_equal'])

    def test_independent_reservations_no_losses(self):
        r = self.run_plan(scenario('independent'), loss=(0,0))
        self.assertEqual(['Ana','Bruno'], [s['holder'] for s in r['round_results'][0]['states']['A']])

    def test_fifo_reserve_cancel(self):
        r = self.run_plan(scenario('fifo'))
        self.assertIsNone(r['round_results'][0]['states']['B'][0]['holder'])

    def test_three_rounds_and_persistence(self):
        r = self.run_plan(scenario('workflow'))
        self.assertEqual('Carla', r['round_results'][-1]['states']['C'][0]['holder'])
        self.assertEqual(3, len(r['round_results'][-1]['histories']['C']))

    def test_five_replicas_multiple_contenders(self):
        peers = ('A','B','C','D','E')
        plan = {'seats': SEATS, 'rounds': [{p:[command(f'{p}-reserve','RESERVE','A1',p)] for p in peers}]}
        r = self.run_plan(plan, peers=peers)
        for log in r['round_results'][0]['logs'].values():
            self.assertEqual(1, sum(x['result']['status']=='ACCEPTED' for x in log))

    def test_no_sqlite_write_before_commit_and_idempotent_commit(self):
        with tempfile.TemporaryDirectory() as td:
            plan = scenario('conflict')
            scripts = plan['rounds'][0]
            with TicketCluster(Path(td)/'precommit', plan['seats'], mode='total') as cluster:
                members = cluster.start()
                rid = uuid.uuid4().hex
                counts = {p:len(c) for p,c in scripts.items()}
                for pid in cluster.peer_ids:
                    cluster._call(pid, 'prepare', rid, members, counts, scripts[pid])
                with self.assertRaises(Fault):
                    cluster._call('A','commit_total',rid)
                cluster._start_phase(rid+':commands', 20)
                for pid in cluster.peer_ids:
                    self.assertEqual([], cluster._call(pid,'read_history'))
                    self.assertIsNone(cluster.read_state(pid)[0]['holder'])
                    cluster._call(pid, 'prepare_proposals', rid)
                with self.assertRaises(Fault):
                    cluster._call('A','commit_total',rid)
                cluster._start_phase(rid+':proposals', 20)
                for pid in cluster.peer_ids:
                    self.assertEqual([], cluster._call(pid,'read_history'))
                    cluster._call(pid,'commit_total',rid)
                    cluster._call(pid,'commit_total',rid)
                    self.assertEqual(2,len(cluster._call(pid,'read_history')))
                self.assertEqual(cluster.read_state('A'),cluster.read_state('B'))
