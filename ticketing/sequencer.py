"""Fixed-primary sequencing of finite rounds; no proposal exchange.

Origins send tentative commands only to the primary. The primary assigns global
positions in its FIFO-delivery order and reliably multicasts the ordered stream.
All members validate the entire stream before applying any database mutation.
"""
from copy import deepcopy
from .store import validate_command


class SequencerRound:
    def __init__(self, peer_id, counts):
        if (not counts or peer_id not in counts or any(type(n) is not int or n < 0
                                                      for n in counts.values())):
            raise ValueError('Invalid sequencing membership/counts')
        self.peer_id = peer_id
        self.counts = dict(counts)
        self.primary = min(counts)
        self.expected = {(pid, i) for pid, n in counts.items() for i in range(n)}
        self.local_expected = (self.expected if peer_id == self.primary else
                               {key for key in self.expected if key[0] == peer_id})
        self.commands = {}
        self.command_ids = set()
        self.ordered = []
        self.ordered_ids = set()
        self.next_origin = dict.fromkeys(counts, 0)

    def accept_command(self, sender, seq, command):
        validate_command(command)
        key = (sender, seq)
        if (type(seq) is not int or key not in self.local_expected or key in self.commands
                or command['command_id'] in self.command_ids
                or (seq and (sender, seq-1) not in self.commands)):
            raise ValueError('Unexpected, duplicate or non-FIFO tentative command')
        self.commands[key] = deepcopy(command)
        self.command_ids.add(command['command_id'])
        return {'tentative': True}

    def outbound_sequence(self):
        if set(self.commands) != self.local_expected:
            raise RuntimeError('Tentative phase incomplete')
        if self.peer_id != self.primary:
            return []
        # dict insertion order is the primary's actual FIFO-delivery order.
        return [{'origin': origin, 'seq': seq, 'command': deepcopy(command)}
                for (origin, seq), command in self.commands.items()]

    def accept_order(self, sender, position, payload):
        if sender != self.primary or type(position) is not int or position != len(self.ordered):
            raise ValueError('Order must be contiguous and originate at the primary')
        if not isinstance(payload, dict):
            raise ValueError('Invalid ordered payload')
        origin, seq, command = (payload.get(k) for k in ('origin','seq','command'))
        validate_command(command)
        if (not isinstance(origin, str) or type(seq) is not int
                or (origin, seq) not in self.expected or self.next_origin[origin] != seq
                or command['command_id'] in self.ordered_ids):
            raise ValueError('Unknown, repeated or non-FIFO ordered command')
        if (origin, seq) in self.commands and self.commands[origin, seq] != command:
            raise ValueError('Sequenced command differs from original')
        self.ordered.append({'sender': origin, 'seq': seq, 'command': deepcopy(command),
                             'order_key': [position+1, self.primary]})
        self.next_origin[origin] += 1
        self.ordered_ids.add(command['command_id'])
        return {'position': position+1, 'sequencer': self.primary}

    def agreed_order(self):
        if (set(self.commands) != self.local_expected or len(self.ordered) != len(self.expected)
                or self.next_origin != self.counts):
            raise RuntimeError('Cannot commit incomplete ordered stream')
        return deepcopy(self.ordered)
