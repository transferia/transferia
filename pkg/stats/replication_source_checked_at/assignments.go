package sourcecheck

// AssignmentSession reports the number of partitions of one source session.
// Until the source confirms initialization, its count is unknown.
type AssignmentSession struct {
	owner *Checks
	meter *Meter
}

func (s *Checks) NewAssignmentSession() *AssignmentSession {
	if s == nil || s.meter == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.readers == nil {
		return nil
	}
	return s.meter.newAssignmentSession(s)
}

// SetWorkerPartitionAssignments records a count known directly by the
// partitioned strategy. Its assignment list covers the whole worker,
// including workers for which no SDK reader exists yet.
// In this mode reader sessions cannot overwrite the worker's count.
// A negative count denotes incomplete reconciliation.
func (m *Meter) SetWorkerPartitionAssignments(count int) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.counts == nil || m.assignmentRegistry == nil {
		return
	}
	m.workerManagesAssignments = true
	m.sessions = nil
	m.setAssignmentCount(count)
}

func (m *Meter) newAssignmentSession(owner *Checks) *AssignmentSession {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.counts == nil || m.assignmentRegistry == nil || m.workerManagesAssignments {
		return nil
	}
	if m.sessions == nil {
		m.sessions = make(map[*AssignmentSession]int)
	}
	session := &AssignmentSession{owner: owner, meter: m}
	m.sessions[session] = -1
	m.publishAssignments()
	return session
}

// Set records the assignment count of this session, including zero.
func (s *AssignmentSession) Set(count int) {
	if s == nil {
		return
	}
	s.meter.mu.Lock()
	defer s.meter.mu.Unlock()
	if previous, ok := s.meter.sessions[s]; ok && previous != count {
		s.meter.sessions[s] = count
		s.meter.publishAssignments()
	}
}

func (s *AssignmentSession) Close() {
	if s == nil {
		return
	}
	s.meter.mu.Lock()
	defer s.meter.mu.Unlock()
	if _, ok := s.meter.sessions[s]; ok {
		delete(s.meter.sessions, s)
		s.meter.publishAssignments()
	}
}

func (m *Meter) closeAssignmentSessions(owner *Checks) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	previous := len(m.sessions)
	for session := range m.sessions {
		if session.owner == owner {
			delete(m.sessions, session)
		}
	}
	if len(m.sessions) != previous {
		m.publishAssignments()
	}
}

// The caller holds mu. Zero means initialized sessions with no assigned
// partitions. No live sessions or an incomplete handshake make the count unknown.
func (m *Meter) publishAssignments() {
	total := -1
	if len(m.sessions) > 0 {
		total = 0
		for _, count := range m.sessions {
			if count < 0 {
				total = -1
				break
			}
			total += count
		}
	}
	m.setAssignmentCount(total)
}

// The caller holds mu. Lazy registration with the initial value prevents a
// concurrent scrape from observing a zero before the first handshake.
func (m *Meter) setAssignmentCount(count int) {
	if m.assignments == nil {
		m.assignments = m.assignmentRegistry.GaugeWithInitialValue("replication.source_partitions_assigned", float64(count))
	}
	m.assignments.Set(float64(count))
}
