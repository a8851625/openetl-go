package pipeline

import (
	"github.com/a8851625/openetl-go/internal/etl/core"
	"time"
)

const observationTableLimit = 256

type TableDeliveryObservation struct {
	Read         int64 `json:"read"`
	Acknowledged int64 `json:"acknowledged"`
}

type RunObservation struct {
	Generation int64                               `json:"generation"`
	StartedAt  *time.Time                          `json:"started_at,omitempty"`
	Tables     map[string]TableDeliveryObservation `json:"tables"`
	Source     *core.ReadProgress                  `json:"source,omitempty"`
	Truncated  bool                                `json:"truncated"`
	Changed    bool                                `json:"changed"`
}

// Managed start calls this under its lifecycle lock before Start resets the
// observation. It does not change an existing active run's observation.
func (r *Runner) SetRunGeneration(generation int64) {
	r.mu.Lock()
	r.nextRunGeneration = generation
	r.mu.Unlock()
}

func (r *Runner) observeDelivery(records []core.Record, acknowledged bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.runObservation.Tables == nil {
		r.runObservation.Tables = make(map[string]TableDeliveryObservation)
	}
	for _, record := range records {
		table := record.Metadata.Table
		if table == "" {
			table = "(unknown)"
		}
		value, exists := r.runObservation.Tables[table]
		if !exists && len(r.runObservation.Tables) >= observationTableLimit {
			r.runObservation.Truncated = true
			continue
		}
		if acknowledged {
			value.Acknowledged++
		} else {
			value.Read++
		}
		r.runObservation.Tables[table] = value
	}
}

func (r *Runner) RunObservation() RunObservation {
	r.mu.RLock()
	out := r.runObservation
	if out.Source != nil {
		copy := core.CloneReadProgress(*out.Source)
		out.Source = &copy
	}
	out.Tables = make(map[string]TableDeliveryObservation, len(r.runObservation.Tables))
	for table, value := range r.runObservation.Tables {
		out.Tables[table] = value
	}
	if r.runObservation.StartedAt != nil {
		value := *r.runObservation.StartedAt
		out.StartedAt = &value
	}
	reader := r.reader
	r.mu.RUnlock()
	if provider, ok := reader.(core.ReadProgressProvider); ok {
		progress := provider.ReadProgress()
		out.Source = &progress
	}
	r.mu.RLock()
	if out.Generation != r.runObservation.Generation || (out.StartedAt != nil && (r.runObservation.StartedAt == nil || !out.StartedAt.Equal(*r.runObservation.StartedAt))) {
		out.Changed = true
		out.Source = nil
		out.Tables = nil
	}
	r.mu.RUnlock()
	return out
}
