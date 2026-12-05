package storage

import "github.com/a8851625/openetl-go/internal/etl/diagnostics"

type DiagnosticEvent = diagnostics.Event
type DiagnosticStore = diagnostics.Store

var DiagnosticKinds = diagnostics.Kinds
var ValidateDiagnosticEvent = diagnostics.ValidateEvent
