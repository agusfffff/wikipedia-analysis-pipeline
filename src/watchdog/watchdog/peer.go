package watchdog

type PeerEventKind byte

const (
	PeerSuspected PeerEventKind = iota + 1
	PeerDown
	PeerUp
)

type PeerEvent struct {
	Kind                       PeerEventKind
	PeerID, Missed             int
	Generation, PrevGeneration uint64
}

type PeerState struct {
	id         int
	threshold  int
	missed     int
	down       bool
	generation uint64
}

func NewPeerState(peerID, missedThreshold int) PeerState {
	return PeerState{id: peerID, threshold: missedThreshold}
}

func (s *PeerState) Miss() []PeerEvent {
	if s.down {
		return nil
	}
	s.missed++
	if s.missed == 1 {
		if s.missed == s.threshold {
			s.down = true
			return []PeerEvent{
				{Kind: PeerSuspected, PeerID: s.id, Missed: s.missed},
				{Kind: PeerDown, PeerID: s.id, Missed: s.missed},
			}
		}
		return []PeerEvent{
			{Kind: PeerSuspected, PeerID: s.id, Missed: s.missed},
		}
	}
	if s.missed == s.threshold {
		s.down = true
		return []PeerEvent{
			{Kind: PeerDown, PeerID: s.id, Missed: s.missed},
		}
	}
	return nil
}

func (s *PeerState) Pong(generation uint64) []PeerEvent {
	s.missed = 0
	prev := s.generation
	s.generation = generation
	if !s.down {
		return nil
	}
	s.down = false
	return []PeerEvent{
		{
			Kind:           PeerUp,
			PeerID:         s.id,
			Generation:     s.generation,
			PrevGeneration: prev,
		},
	}
}
