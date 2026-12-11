package source

import (
	"github.com/a8851625/openetl-go/internal/etl/core"
	"testing"
)

func TestSnapshotReadProgressCopiesFactsWithoutChangingCheckpointCursors(t *testing.T) {
	r := &snapshotCDCReader{phase: "snapshot", readProgress: map[string]core.TableReadProgress{"empty": {}, "resumed": {Resumed: true}, "orders": {}}, tableLastIDs: map[string]int64{"orders": 90}, snapshotReadIDs: map[string]int64{"orders": 100}}
	r.markSnapshotEmitted("orders")
	r.markReadComplete("orders", false)
	r.markReadComplete("empty", false)
	r.markReadComplete("resumed", false)
	progress := r.ReadProgress()
	if !progress.Tables["empty"].Complete || progress.Tables["empty"].RowsEmitted != 0 || !progress.Tables["resumed"].Resumed || progress.Tables["orders"].RowsEmitted != 1 {
		t.Fatal("read progress facts lost")
	}
	progress.Tables["orders"] = core.TableReadProgress{}
	if r.ReadProgress().Tables["orders"].RowsEmitted != 1 || r.tableLastIDs["orders"] != 90 || r.snapshotReadIDs["orders"] != 100 {
		t.Fatal("observation mutated cursors or retained facts")
	}
}
