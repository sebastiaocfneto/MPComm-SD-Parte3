"""Ticket replica using two reliable multicast phases and local total-order delivery."""
from copy import deepcopy

from reliable_multicast import RoundState, MulticastSender
from ticketing.total_order import ProposalRound
from ticketing_peer import TicketPeer, build_parser


class TotalOrderPeer(TicketPeer):
    def __init__(self, args):
        super().__init__(args)
        self.round_id = None
        self.phase = None
        self.agreement = None
        self.tentative = None
        self.tentative_stats = None
        self.ordered = None

    def _prepare_phase(self, phase, members, counts, commands, callback):
        self.phase = phase
        self.state = RoundState(f'{self.round_id}:{phase}', self.peer_id, members,
                                counts=counts, on_deliver=callback)
        self.commands = deepcopy(commands)
        self.sender = MulticastSender(self.state, self.udp.sendto,
            retry_seconds=self.args.retry_ms / 1000,
            max_attempts=self.args.max_attempts,
            interval_seconds=self.args.interval_ms / 1000,
            commands=self.commands, local_preapplied=True)
        self.local_staged = False

    def prepare(self, round_id, members, counts, my_commands):
        if not isinstance(round_id, str) or not round_id or not isinstance(my_commands, list):
            raise ValueError('Invalid round arguments')
        if len(my_commands) != counts.get(self.peer_id):
            raise ValueError('Local script does not match count')
        with self.lock:
            if self.round_id is not None and self.ordered is None:
                raise RuntimeError('Previous total-order round has not committed')
            if self.round_id == round_id:
                raise ValueError('Round ID already used')
            self.round_id = round_id
            self.agreement = ProposalRound(self.peer_id, counts)
            self.tentative = self.tentative_stats = self.ordered = None
            self._prepare_phase('commands', members, counts, my_commands,
                                self.agreement.accept_command)
        return True

    def _require_complete(self, round_id, phase):
        if self.round_id != round_id or self.phase != phase:
            raise ValueError('Incorrect total-order round or phase')
        stats = self.state.stats()
        if not stats['tx_complete'] or not stats['rx_complete'] or stats['error']:
            raise RuntimeError(f'Phase {phase} incomplete: {stats}')
        return stats

    def prepare_proposals(self, round_id):
        with self.lock:
            stats = self._require_complete(round_id, 'commands')
            self.tentative = deepcopy(self.state.delivered)
            self.tentative_stats = stats
            commands = self.agreement.outbound_proposals()
            members = list(self.state.members.values())
            counts = {pid: len(commands) for pid in self.state.members}
            self._prepare_phase('proposals', members, counts, commands,
                                self.agreement.accept_proposal)
        return True

    def commit_total(self, round_id):
        """The caller supplies only round ID, never a sequence or agreed key."""
        with self.lock:
            self._require_complete(round_id, 'proposals')
            if self.ordered is not None:
                return True
            ordered = self.agreement.agreed_order()
            # No application write before this point, including local commands.
            # All operations in this round are committed atomically *locally*.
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
                raise RuntimeError('No completed total-order round')
            with self.state.lock:
                return {'tentative': deepcopy(self.tentative),
                        'proposals': deepcopy(self.state.delivered),
                        'phase_stats': {'commands': deepcopy(self.tentative_stats),
                                        'proposals': self.state.stats()}}


def main():
    TotalOrderPeer(build_parser().parse_args()).serve()


if __name__ == '__main__':
    main()
