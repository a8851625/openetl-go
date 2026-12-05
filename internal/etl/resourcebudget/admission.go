package resourcebudget

import (
	"errors"
	"sync"
)

var ErrAdmissionRejected = errors.New("resource admission rejected: running pipeline limit reached")

type AdmissionSnapshot struct {
	Active        int   `json:"active_pipelines"`
	Limit         int   `json:"max_running_pipelines"`
	RejectedTotal int64 `json:"admission_rejected_total"`
	Waiting       int   `json:"waiting_pipelines"`
}

type Admission struct {
	mu              sync.Mutex
	active, waiting map[string]bool
	limit           int
	rejected        int64
}

func NewAdmission(limit int) *Admission {
	return &Admission{active: map[string]bool{}, waiting: map[string]bool{}, limit: limit}
}
func (a *Admission) Snapshot() AdmissionSnapshot {
	if a == nil {
		return AdmissionSnapshot{}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return AdmissionSnapshot{Active: len(a.active), Limit: a.limit, RejectedTotal: a.rejected, Waiting: len(a.waiting)}
}
func (a *Admission) Acquire(id string) (func(), error) {
	if a == nil {
		return func() {}, nil
	}
	a.mu.Lock()
	if a.active[id] || a.limit > 0 && len(a.active) >= a.limit {
		a.rejected++
		a.waiting[id] = true
		a.mu.Unlock()
		return nil, ErrAdmissionRejected
	}
	a.active[id] = true
	delete(a.waiting, id)
	a.mu.Unlock()
	var once sync.Once
	return func() { once.Do(func() { a.mu.Lock(); delete(a.active, id); a.mu.Unlock() }) }, nil
}

func (a *Admission) ForgetWaiting(id string) {
	if a != nil {
		a.mu.Lock()
		delete(a.waiting, id)
		a.mu.Unlock()
	}
}
