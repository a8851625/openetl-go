package core

// ReadProgress describes producer facts only. Completion does not imply sink
// acknowledgement or checkpoint durability. No business values are retained.
type TableReadProgress struct {
	RowsEmitted int64 `json:"rows_emitted"`
	Complete    bool  `json:"complete"`
	Resumed     bool  `json:"resumed"`
	Skipped     bool  `json:"skipped"`
}

type ReadProgress struct {
	Phase     string                       `json:"phase"`
	Tables    map[string]TableReadProgress `json:"tables"`
	Truncated bool                         `json:"truncated"`
}

type ReadProgressProvider interface{ ReadProgress() ReadProgress }

func CloneReadProgress(value ReadProgress) ReadProgress {
	out := value
	out.Tables = make(map[string]TableReadProgress, len(value.Tables))
	for table, progress := range value.Tables {
		out.Tables[table] = progress
	}
	return out
}
