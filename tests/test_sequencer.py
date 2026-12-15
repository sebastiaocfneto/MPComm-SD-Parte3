"""Invariants and real-process regressions for the primary-based protocol."""
import tempfile
import unittest
import uuid
from pathlib import Path
from xmlrpc.client import Fault
from reliable_multicast import RoundState
from run_ticketing import TicketCluster, execute
from ticketing.scenarios import scenario, command, SEATS
from ticketing.sequencer import SequencerRound


class SequencerUnitTests(unittest.TestCase):
    def setUp(self):
        self.counts = {'A': 1, 'B': 2, 'C': 0}
        self.a = command('a','RESERVE','A2','Ana')
        self.b = command('b','RESERVE','A1','Bruno')
        self.c = command('c','CANCEL','A1','Bruno')
        self.books = {pid: SequencerRound(pid,self.counts) for pid in self.counts}
        self.books['A'].accept_command('B',0,self.b)
        self.books['A'].accept_command('A',0,self.a)
        self.books['A'].accept_command('B',1,self.c)
        self.books['B'].accept_command('B',0,self.b)
        self.books['B'].accept_command('B',1,self.c)
        self.stream = self.books['A'].outbound_sequence()

    def test_single_sequencer_preserves_actual_fifo_arrival_order(self):
        self.assertEqual(['b','a','c'],[p['command']['command_id'] for p in self.stream])
        self.assertEqual([],self.books['B'].outbound_sequence())
        for book in self.books.values():
            for i,payload in enumerate(self.stream):
                book.accept_order('A',i,payload)
        self.assertEqual(self.books['A'].agreed_order(),self.books['B'].agreed_order())
        self.assertEqual(self.books['A'].agreed_order(),self.books['C'].agreed_order())

    def test_reject_nonprimary_and_gap(self):
        with self.assertRaises(ValueError):
            self.books['C'].accept_order('B',0,self.stream[0])
        with self.assertRaises(ValueError):
            self.books['C'].accept_order('A',1,self.stream[0])

    def test_reject_out_of_order_origin_and_wrong_payload(self):
        with self.assertRaises(ValueError):
            self.books['B'].accept_order('A',0,self.stream[2])
        with self.assertRaises(ValueError):
            self.books['B'].accept_order('A',0,dict(self.stream[0],command=dict(self.b,customer='Other')))

    def test_reject_repeated_origin_or_id(self):
        book=self.books['C']
        book.accept_order('A',0,self.stream[0])
        with self.assertRaises(ValueError):
            book.accept_order('A',1,self.stream[0])
        with self.assertRaises(ValueError):
            book.accept_order('A',1,dict(self.stream[1],command=dict(self.a,command_id='b')))

    def test_missing_command_or_sequence_cannot_commit(self):
        book=SequencerRound('A',self.counts)
        with self.assertRaises(RuntimeError):
            book.outbound_sequence()
        with self.assertRaises(RuntimeError):
            self.books['B'].agreed_order()
        self.books['B'].accept_order('A',0,self.stream[0])
        with self.assertRaises(RuntimeError):
            self.books['B'].agreed_order()

    def test_directed_transport_does_not_expect_unrouted_messages(self):
        members=[{'id':pid} for pid in self.counts]
        state=RoundState('x','B',members,counts=self.counts,routes={'A':[],'B':['A'],'C':['A']})
        self.assertFalse(state.receive_data('A',0))
        self.assertFalse(state.receive_fin('C',0))
        self.assertTrue(state.receive_data('B',1))
        self.assertTrue(state.receive_fin('B',2))
        self.assertFalse(state.all_received())
        self.assertTrue(state.receive_data('B',0))
        self.assertTrue(state.all_received())


class SequencerIntegration(unittest.TestCase):
    def run_plan(self, plan, peers=('A','B','C'), loss=(1,3), mode='sequencer'):
        with tempfile.TemporaryDirectory() as td:
            r=execute(plan,output_dir=Path(td)/'run',peer_ids=peers,
                      drop_data_every=loss[0],drop_ack_every=loss[1],mode=mode)
        for k in ('all_fifo_valid','all_complete','all_states_equal','all_orders_equal',
                  'all_histories_equal','all_results_equal'):
            self.assertTrue(r[k],k)
        return r

    def test_conflict_one_winner_under_losses_and_lower_cost(self):
        plan=scenario('conflict')
        seq=self.run_plan(plan)
        base=self.run_plan(plan,mode='total')
        self.assertGreater(seq['retransmissions'],0)
        self.assertLess(seq['udp_datagrams'],base['udp_datagrams'])
        for log in seq['round_results'][0]['logs'].values():
            self.assertEqual(['ACCEPTED','REJECTED'],[x['result']['status'] for x in log])
        self.assertTrue(seq['round_results'][0]['keys_equal'])

    def test_cost_without_losses_matches_directed_formula(self):
        r=self.run_plan(scenario('conflict'),loss=(0,0))
        self.assertEqual(18,r['udp_datagrams'])
        self.assertEqual(0,r['retransmissions'])
        phases=r['round_results'][0]['phase_stats']
        self.assertEqual(0,phases['A']['commands']['sent_udp'])
        self.assertEqual(0,phases['B']['sequence']['sent_udp'])
        self.assertEqual(0,phases['C']['sequence']['sent_udp'])
        self.assertTrue(all(p['primary']=='A' for p in r['round_results'][0]['protocols'].values()))

    def test_independent_and_fifo_cancel(self):
        a=self.run_plan(scenario('independent'),loss=(0,0))
        self.assertEqual(['Ana','Bruno'],[s['holder'] for s in a['round_results'][0]['states']['A']])
        b=self.run_plan(scenario('fifo'))
        self.assertIsNone(b['round_results'][0]['states']['A'][0]['holder'])

    def test_three_rounds_persist_and_primary_without_local_command(self):
        r=self.run_plan(scenario('workflow'))
        self.assertEqual('Carla',r['round_results'][-1]['states']['C'][0]['holder'])
        self.assertEqual(3,len(r['round_results'][-1]['histories']['C']))
        self.assertEqual(0,r['round_results'][1]['counts_by_sender']['A'])

    def test_five_replicas_multiple_contenders(self):
        peers=tuple('ABCDE')
        plan={'seats':SEATS,'rounds':[{p:[command(p,'RESERVE','A1',p)] for p in peers}]}
        r=self.run_plan(plan,peers)
        for log in r['round_results'][0]['logs'].values():
            self.assertEqual(1,sum(x['result']['status']=='ACCEPTED' for x in log))

    def test_no_mutation_before_complete_order_and_idempotent_commit(self):
        plan=scenario('conflict'); scripts=plan['rounds'][0]
        with tempfile.TemporaryDirectory() as td:
            with TicketCluster(Path(td)/'precommit',plan['seats'],mode='sequencer') as cluster:
                members=cluster.start(); rid=uuid.uuid4().hex
                counts={p:len(c) for p,c in scripts.items()}
                for pid in cluster.peer_ids:
                    cluster._call(pid,'prepare',rid,members,counts,scripts[pid])
                with self.assertRaises(Fault):
                    cluster._call('A','commit_sequence',rid)
                with self.assertRaises(Fault):
                    cluster._call('A','prepare_sequence',rid)
                cluster._start_phase(rid+':commands',20)
                for pid in cluster.peer_ids:
                    self.assertEqual([],cluster._call(pid,'read_history'))
                    cluster._call(pid,'prepare_sequence',rid)
                with self.assertRaises(Fault):
                    cluster._call('B','commit_sequence',rid)
                cluster._start_phase(rid+':sequence',20)
                for pid in cluster.peer_ids:
                    self.assertEqual([],cluster._call(pid,'read_history'))
                    cluster._call(pid,'commit_sequence',rid)
                    cluster._call(pid,'commit_sequence',rid)
                    self.assertEqual(2,len(cluster._call(pid,'read_history')))
                self.assertEqual(cluster.read_state('A'),cluster.read_state('B'))

    def test_zero_commands_round(self):
        r=self.run_plan({'seats':SEATS,'rounds':[{p:[] for p in 'ABC'}]},loss=(0,0))
        self.assertEqual(8,r['udp_datagrams'])
        self.assertEqual([],r['round_results'][0]['logs']['A'])
