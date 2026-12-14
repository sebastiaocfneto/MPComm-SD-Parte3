"""Decentralized, two-phase timestamp agreement for finite multicast rounds.

Every replica independently proposes one logical timestamp per tentative command,
then reliably multicasts its proposals. The maximum (clock, proposer) for a
command is its agreed key. No coordinator computes or distributes an ordering.
All proposals must arrive before any application delivery. This is a round-based
variant of proposal/agreement algorithms, not an online ISIS implementation.
"""
from copy import deepcopy

from .store import validate_command


class ProposalRound:
    def __init__(self, peer_id, counts):
        if peer_id not in counts:
            raise ValueError('Replica not in membership')
        self.peer_id = peer_id
        self.counts = dict(counts)
        self.expected = {(pid, seq) for pid, n in counts.items() for seq in range(n)}
        self.commands = {}
        self.ids = set()
        self.clock = 0
        self.proposals = {pid: {} for pid in counts}

    def accept_command(self, sender, seq, command):
        """Called only by the reliable FIFO transport, not by the database."""
        validate_command(command)
        key = (sender, seq)
        if key not in self.expected or key in self.commands:
            raise ValueError('Unexpected or repeated tentative command')
        if command['command_id'] in self.ids:
            raise ValueError('Duplicate application command ID in round')
        # Ensure FIFO even if this component is used without the transport.
        if seq and (sender, seq - 1) not in self.commands:
            raise ValueError('Tentative command violates sender FIFO')
        self.ids.add(command['command_id'])
        self.commands[key] = deepcopy(command)
        self.clock += 1
        self.proposals[self.peer_id][key] = self.clock
        return {'proposed_clock': self.clock, 'proposer': self.peer_id}

    def outbound_proposals(self):
        if set(self.commands) != self.expected:
            raise RuntimeError('Cannot propose before all tentative commands arrive')
        # Multicast all proposals, in local proposal-clock order. Each logical
        # proposal is a separate DATA payload (no batching optimization).
        return [dict(origin=origin, seq=seq, command_id=self.commands[origin, seq]['command_id'],
                     clock=clock)
                for (origin, seq), clock in sorted(self.proposals[self.peer_id].items(),
                                                  key=lambda item: item[1])]

    def accept_proposal(self, proposer, transport_seq, proposal):
        if proposer not in self.proposals or not isinstance(proposal, dict):
            raise ValueError('Unknown proposer or invalid proposal')
        origin, seq, clock = (proposal.get(k) for k in ('origin', 'seq', 'clock'))
        if (not isinstance(origin, str) or type(seq) is not int or type(clock) is not int
                or clock < 1 or clock > len(self.expected) or clock != transport_seq + 1):
            raise ValueError('Malformed proposal timestamp')
        key = (origin, seq)
        if key not in self.commands or proposal.get('command_id') != self.commands[key]['command_id']:
            raise ValueError('Proposal for unknown or mismatched command')
        table = self.proposals[proposer]
        if key in table and (proposer != self.peer_id or table[key] != clock):
            raise ValueError('Conflicting or repeated proposal')
        table[key] = clock
        return {'accepted': True}

    def agreed_order(self):
        if set(self.commands) != self.expected:
            raise RuntimeError('Tentative phase incomplete')
        for proposer, table in self.proposals.items():
            if set(table) != self.expected:
                raise RuntimeError(f'Missing proposals from {proposer}')
            if set(table.values()) != set(range(1, len(self.expected) + 1)):
                raise ValueError(f'Non-unique or missing logical timestamps from {proposer}')
            for origin, count in self.counts.items():
                if any(table[origin, seq] >= table[origin, seq + 1] for seq in range(count - 1)):
                    raise ValueError(f'Proposal order violates FIFO: {proposer}/{origin}')
        result = []
        for key, command in self.commands.items():
            agreed = max((table[key], proposer) for proposer, table in self.proposals.items())
            result.append({'sender': key[0], 'seq': key[1], 'command': deepcopy(command),
                           'order_key': list(agreed)})
        result.sort(key=lambda row: tuple(row['order_key']))
        if len({tuple(row['order_key']) for row in result}) != len(result):
            raise ValueError('Non-unique agreed keys')
        return result
