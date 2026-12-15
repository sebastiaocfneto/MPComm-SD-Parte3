"""Ticket replica with directed reliable submission and primary multicast."""
from copy import deepcopy
from reliable_multicast import RoundState, MulticastSender
from ticketing.sequencer import SequencerRound
from ticketing_peer import TicketPeer, build_parser


class SequencerPeer(TicketPeer):
    def __init__(self, args):
        super().__init__(args)
        self.round_id = None
        self.phase = None
        self.agreement = None
        self.tentative = None
        self.tentative_stats = None
        self.ordered = None

    def _prepare_phase(self, phase, members, counts, commands, callback, routes):
        self.phase = phase
        self.state = RoundState(f'{self.round_id}:{phase}', self.peer_id, members,
                                counts=counts, on_deliver=callback, routes=routes)
        self.commands = deepcopy(commands)
        self.sender = MulticastSender(self.state, self.udp.sendto,
            retry_seconds=self.args.retry_ms / 1000,
            max_attempts=self.args.max_attempts,
            interval_seconds=self.args.interval_ms / 1000,
            commands=self.commands, local_preapplied=True)
        self.local_staged = False

    def prepare(self, round_id, members, counts, my_commands):
        if (not isinstance(round_id, str) or not round_id or not isinstance(my_commands, list)
                or len(my_commands) != counts.get(self.peer_id)):
            raise ValueError('Invalid round arguments')
        with self.lock:
            if self.round_id is not None and self.ordered is None:
                raise RuntimeError('Previous sequencer round has not committed')
            if self.round_id == round_id:
                raise ValueError('Round ID already used')
            self.agreement = SequencerRound(self.peer_id, counts)
            self.round_id = round_id
            self.tentative = self.tentative_stats = self.ordered = None
            primary = self.agreement.primary
            routes = {pid: [primary] if pid != primary else [] for pid in counts}
            self._prepare_phase('commands', members, counts, my_commands,
                                self.agreement.accept_command, routes)
        return True

    def _require_complete(self, round_id, phase):
        if self.round_id != round_id or self.phase != phase:
            raise ValueError('Incorrect sequencer round or phase')
        stats = self.state.stats()
        if not stats['tx_complete'] or not stats['rx_complete'] or stats['error']:
            raise RuntimeError(f'Phase {phase} incomplete: {stats}')
        return stats

    def prepare_sequence(self, round_id):
        with self.lock:
            self.tentative_stats = self._require_complete(round_id, 'commands')
            self.tentative = deepcopy(self.state.delivered)
            members = list(self.state.members.values())
            primary = self.agreement.primary
            commands = self.agreement.outbound_sequence()
            counts = {pid: len(self.agreement.expected) if pid == primary else 0
                      for pid in self.state.members}
            routes = {pid: [p for p in counts if p != primary] if pid == primary else []
                      for pid in counts}
            self._prepare_phase('sequence', members, counts, commands,
                                self.agreement.accept_order, routes)
        return True

    def commit_sequence(self, round_id):
        with self.lock:
            self._require_complete(round_id, 'sequence')
            if self.ordered is not None:
                return True
            ordered = self.agreement.agreed_order()
            results = self.store.apply_batch(ordered)
            for row, result in zip(ordered, results):
                row['result'] = result
            self.ordered = ordered
        return True

    def read_log(self):
        with self.lock:
            return deepcopy(self.ordered) if self.ordered is not None else []

    def read_protocol(self):
        with self.lock:
            if self.ordered is None:
                raise RuntimeError('No completed sequencer round')
            with self.state.lock:
                return {'primary': self.agreement.primary,
                        'tentative': deepcopy(self.tentative),
                        'sequence': deepcopy(self.state.delivered),
                        'phase_stats': {'commands': deepcopy(self.tentative_stats),
                                        'sequence': self.state.stats()}}


if __name__ == '__main__':
    SequencerPeer(build_parser().parse_args()).serve()
