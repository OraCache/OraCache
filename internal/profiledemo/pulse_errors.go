package profiledemo

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"net"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// PulseDependencyErrorVersion identifies the bounded, privacy-safe error taxonomy.
const PulseDependencyErrorVersion = "dependency-v1"

type pulseStage string

const (
	stageUnknown         pulseStage = "unknown"
	stageStripeLock      pulseStage = "stripe_lock"
	stageMissLock        pulseStage = "miss_lock"
	stageDBSelect        pulseStage = "db_select"
	stageDBUpdate        pulseStage = "db_update"
	stageCacheGet        pulseStage = "cache_get"
	stageCacheRecheck    pulseStage = "cache_recheck"
	stageCacheFill       pulseStage = "cache_fill"
	stageCacheInvalidate pulseStage = "cache_invalidate"
	stageCacheConflict   pulseStage = "cache_conflict_recheck"
)

type pulseCause string

const (
	causeUnknown           pulseCause = "unknown"
	causeDeadline          pulseCause = "deadline"
	causeCancelled         pulseCause = "cancelled"
	causeNetworkTimeout    pulseCause = "network_timeout"
	causeNetwork           pulseCause = "network"
	causeIntegrity         pulseCause = "integrity"
	causeProtocol          pulseCause = "protocol_status"
	causeConflict          pulseCause = "conflict"
	causeDBConnection      pulseCause = "db_connection"
	causeDBQueryCancelled  pulseCause = "db_query_cancelled"
	causeDBSerialization   pulseCause = "db_serialization"
	causeDBDeadlock        pulseCause = "db_deadlock"
	causeDBLockUnavailable pulseCause = "db_lock_unavailable"
	causeDBResource        pulseCause = "db_resource"
	causeDBConstraint      pulseCause = "db_constraint"
	causeDBOther           pulseCause = "db_other"
)

// PulseDependencyError contains only finite categories, never a dependency's
// message, query, credentials, key, payload, URL or unbounded SQLSTATE.
type PulseDependencyError struct {
	Operation string     `json:"operation"`
	Stage     pulseStage `json:"stage"`
	Cause     pulseCause `json:"cause"`
	Count     int        `json:"count"`
}

// Valid checks the wire categories at the benchmark boundary. The version
// determines compatibility; unknown values are not silently accepted as facts.
func (e PulseDependencyError) Valid() bool {
	if (e.Operation != "read" && e.Operation != "write") || e.Count <= 0 {
		return false
	}
	if !slices.Contains([]pulseStage{stageUnknown, stageStripeLock, stageMissLock, stageDBSelect, stageDBUpdate, stageCacheGet, stageCacheRecheck, stageCacheFill, stageCacheInvalidate, stageCacheConflict}, e.Stage) {
		return false
	}
	if slices.Contains([]pulseCause{causeUnknown, causeDeadline, causeCancelled, causeNetworkTimeout, causeNetwork, causeIntegrity, causeProtocol, causeConflict, causeDBConnection, causeDBQueryCancelled, causeDBSerialization, causeDBDeadlock, causeDBLockUnavailable, causeDBResource, causeDBConstraint, causeDBOther}, e.Cause) {
		return true
	}
	for c := codes.Canceled; c <= codes.Unauthenticated; c++ {
		if e.Cause == grpcCause(c) {
			return true
		}
	}
	return false
}

// ValidatePulseDependencyErrors requires exactly one class per failed handler
// for a versioned ledger. Absence of the old field is intentionally compatible.
func ValidatePulseDependencyErrors(version string, counts []PulseDependencyError, read, write int) bool {
	if version == "" {
		return len(counts) == 0
	}
	if version != PulseDependencyErrorVersion || read < 0 || write < 0 || len(counts) > 640 {
		return false
	}
	seen := map[PulseDependencyError]bool{}
	for _, e := range counts {
		if !e.Valid() {
			return false
		}
		key := e
		key.Count = 0
		if seen[key] {
			return false
		}
		seen[key] = true
		if e.Operation == "read" {
			if e.Count > read {
				return false
			}
			read -= e.Count
		} else {
			if e.Count > write {
				return false
			}
			write -= e.Count
		}
	}
	return read == 0 && write == 0
}

func grpcCause(c codes.Code) pulseCause {
	switch c {
	case codes.Canceled:
		return "grpc_cancelled"
	case codes.Unknown:
		return "grpc_unknown"
	case codes.InvalidArgument:
		return "grpc_invalid_argument"
	case codes.DeadlineExceeded:
		return "grpc_deadline_exceeded"
	case codes.NotFound:
		return "grpc_not_found"
	case codes.AlreadyExists:
		return "grpc_already_exists"
	case codes.PermissionDenied:
		return "grpc_permission_denied"
	case codes.ResourceExhausted:
		return "grpc_resource_exhausted"
	case codes.FailedPrecondition:
		return "grpc_failed_precondition"
	case codes.Aborted:
		return "grpc_aborted"
	case codes.OutOfRange:
		return "grpc_out_of_range"
	case codes.Unimplemented:
		return "grpc_unimplemented"
	case codes.Internal:
		return "grpc_internal"
	case codes.Unavailable:
		return "grpc_unavailable"
	case codes.DataLoss:
		return "grpc_data_loss"
	case codes.Unauthenticated:
		return "grpc_unauthenticated"
	default:
		return causeUnknown
	}
}

func dependencyCause(err error) pulseCause {
	switch {
	case errors.Is(err, errPulseIntegrity), errors.Is(err, sql.ErrNoRows):
		return causeIntegrity
	case errors.Is(err, context.DeadlineExceeded):
		return causeDeadline
	case errors.Is(err, context.Canceled):
		return causeCancelled
	case errors.Is(err, driver.ErrBadConn):
		return causeDBConnection
	}
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		switch pg.Code {
		case "57014":
			return causeDBQueryCancelled
		case "40001":
			return causeDBSerialization
		case "40P01":
			return causeDBDeadlock
		case "55P03":
			return causeDBLockUnavailable
		}
		switch {
		case strings.HasPrefix(pg.Code, "08"):
			return causeDBConnection
		case strings.HasPrefix(pg.Code, "53"):
			return causeDBResource
		case strings.HasPrefix(pg.Code, "23"):
			return causeDBConstraint
		default:
			return causeDBOther
		}
	}
	if st, ok := status.FromError(err); ok {
		return grpcCause(st.Code())
	}
	if pgconn.Timeout(err) {
		return causeNetworkTimeout
	}
	var n net.Error
	if errors.As(err, &n) {
		if n.Timeout() {
			return causeNetworkTimeout
		}
		return causeNetwork
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return causeNetwork
	}
	return causeUnknown
}

// notePulseFailure annotates a measured failure without changing the existing
// error, HTTP status, retry behavior, SQL counts or manual profile semantics.
func notePulseFailure(ctx context.Context, stage pulseStage, err error) error {
	if err != nil {
		notePulseCause(ctx, stage, dependencyCause(err))
	}
	return err
}
func notePulseCause(ctx context.Context, stage pulseStage, cause pulseCause) {
	if m := pulseMeter(ctx); m != nil {
		m.failureStage = stage
		m.failureCause = cause
	}
}
