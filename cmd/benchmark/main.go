// Command benchmark exercises the composed scheduler deployment and writes
// raw per-job measurements plus a machine-readable summary for each run.
package main

import (
	"context"
	"crypto/tls"
	"encoding/csv"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	apiv1 "github.com/parsarazor/distributed-job-scheduler/pkg/api/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

const (
	jobNoop = "benchmark-noop"
	jobHold = "benchmark-hold"
)

type options struct {
	mode              string
	runID             string
	outDir            string
	schedulerAddr     string
	databaseURL       string
	adminToken        string
	insecure          bool
	composeDir        string
	tenants           int
	maxInFlight       int
	submitters        int
	targetOutstanding int
	rate              float64
	warmup            time.Duration
	duration          time.Duration
	batch             int
	kills             int
	pause             time.Duration
}

type tenantCred struct {
	id   string
	key  string
	name string
}

type submissionObs struct {
	Key        string    `json:"key"`
	JobID      string    `json:"job_id"`
	TenantID   string    `json:"tenant_id"`
	AcceptedAt time.Time `json:"accepted_at"`
	Attempts   int       `json:"attempts"`
	Err        string    `json:"error,omitempty"`
}

type harness struct {
	opts         options
	client       apiv1.SchedulerServiceClient
	conn         *grpc.ClientConn
	db           *pgxpool.Pool
	tenants      []tenantCred
	observations sync.Map

	offered         atomic.Int64
	accepted        atomic.Int64
	submitFailures  atomic.Int64
	submitRPCErrors atomic.Int64
	terminalCount   atomic.Int64
}

type jobRow struct {
	ID            string
	TenantID      string
	CreatedAt     time.Time
	UpdatedAt     time.Time
	DispatchedAt  *time.Time
	Status        string
	AttemptCount  int
	MaxAttempts   int
	FencingToken  int64
	SubmitLocal   time.Time
	SubmitKey     string
	ClaimedAt     *time.Time
	CompletionAt  *time.Time
	TerminalAt    *time.Time
	RunningEvents int
	TerminalEvent int
}

type eventRow struct {
	JobID      string
	From       string
	To         string
	OccurredAt time.Time
	WorkerID   string
	Message    string
}

type runData struct {
	jobs   map[string]*jobRow
	events map[string][]eventRow
}

type analysis struct {
	JobsInDB                  int     `json:"jobs_in_db"`
	LogicalOffered            int64   `json:"logical_offered"`
	SubmitAccepted            int64   `json:"submit_accepted"`
	SubmitFailures            int64   `json:"submit_failures"`
	SubmitRPCErrors           int64   `json:"submit_rpc_errors"`
	Succeeded                 int     `json:"succeeded"`
	Dead                      int     `json:"dead"`
	Cancelled                 int     `json:"cancelled"`
	NonTerminalAfterDrain     int     `json:"non_terminal_after_drain"`
	JobsTerminalExactlyOnce   int     `json:"jobs_terminal_exactly_once"`
	DuplicateTerminalJobs     int     `json:"duplicate_terminal_jobs"`
	RunningEvents             int     `json:"running_events"`
	TerminalEvents            int     `json:"terminal_events"`
	DispatchP50MS             float64 `json:"dispatch_p50_ms"`
	DispatchP99MS             float64 `json:"dispatch_p99_ms"`
	DispatchSamples           int     `json:"dispatch_samples"`
	CompletionP50MS           float64 `json:"completion_p50_ms"`
	CompletionP99MS           float64 `json:"completion_p99_ms"`
	CompletionSamples         int     `json:"completion_samples"`
	SucceededInWindow         int     `json:"succeeded_in_window"`
	FailedCompletionsInWindow int     `json:"failed_completions_in_window"`
	ThroughputJobsPerSecond   float64 `json:"throughput_jobs_per_second"`
}

func main() {
	var opts options
	flag.StringVar(&opts.mode, "mode", "smoke", "smoke, throughput, latency, chaos, broker, or db")
	flag.StringVar(&opts.runID, "run-id", "bench-"+time.Now().UTC().Format("20060102T150405.000000000"), "unique run identifier")
	flag.StringVar(&opts.outDir, "out", "benchmark-results", "output directory")
	flag.StringVar(&opts.schedulerAddr, "scheduler", "127.0.0.1:50051", "scheduler gRPC address")
	flag.StringVar(&opts.databaseURL, "database", "postgres://scheduler:scheduler@127.0.0.1:55432/scheduler?sslmode=disable", "Postgres DSN")
	opts.adminToken = os.Getenv("ADMIN_TOKEN")
	flag.BoolVar(&opts.insecure, "insecure", false, "use plaintext gRPC (required for the local Compose scheduler)")
	flag.StringVar(&opts.composeDir, "compose-dir", ".", "directory containing docker-compose.yml and benchmark.compose.yml")
	flag.IntVar(&opts.tenants, "tenants", 20, "tenants per run")
	flag.IntVar(&opts.maxInFlight, "tenant-max-in-flight", 25, "per-tenant dispatched/running cap")
	flag.IntVar(&opts.submitters, "submitters", 32, "concurrent submission goroutines")
	flag.IntVar(&opts.targetOutstanding, "target-outstanding", 500, "adaptive outstanding-job target for throughput")
	flag.Float64Var(&opts.rate, "rate", 100, "fixed offered jobs/second in latency mode")
	flag.DurationVar(&opts.warmup, "warmup", 10*time.Second, "throughput warmup after backlog forms")
	flag.DurationVar(&opts.duration, "duration", 60*time.Second, "measurement window")
	flag.IntVar(&opts.batch, "batch", 4000, "batch size for disruption tests")
	flag.IntVar(&opts.kills, "kills", 3, "worker SIGKILL count in chaos mode")
	flag.DurationVar(&opts.pause, "pause", 5*time.Second, "Postgres pause duration in db mode")
	flag.Parse()
	if err := run(opts); err != nil {
		fmt.Fprintln(os.Stderr, "benchmark:", err)
		os.Exit(1)
	}
}

func run(opts options) error {
	if opts.adminToken == "" {
		return errors.New("ADMIN_TOKEN is required")
	}
	composeDir, err := filepath.Abs(opts.composeDir)
	if err != nil {
		return err
	}
	for _, file := range []string{"docker-compose.yml", "benchmark.compose.yml"} {
		if _, err := os.Stat(filepath.Join(composeDir, file)); err != nil {
			return fmt.Errorf("compose directory %s lacks %s: %w", composeDir, file, err)
		}
	}
	opts.composeDir = composeDir
	if opts.tenants <= 0 || opts.submitters <= 0 || opts.batch <= 0 {
		return errors.New("tenants, submitters and batch must be positive")
	}
	h, err := newHarness(opts)
	if err != nil {
		return err
	}
	defer h.close()
	if err := h.provisionTenants(context.Background()); err != nil {
		return err
	}
	dir := filepath.Join(opts.outDir, opts.runID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	switch opts.mode {
	case "smoke":
		return h.runSmoke(dir)
	case "throughput":
		return h.runThroughput(dir)
	case "latency":
		return h.runLatency(dir)
	case "chaos":
		return h.runChaos(dir)
	case "broker":
		return h.runBroker(dir)
	case "db":
		return h.runDatabase(dir)
	default:
		return fmt.Errorf("unknown mode %q", opts.mode)
	}
}

func newHarness(opts options) (*harness, error) {
	transportCredentials := credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
	if opts.insecure {
		transportCredentials = insecure.NewCredentials()
	}
	conn, err := grpc.NewClient(opts.schedulerAddr, grpc.WithTransportCredentials(transportCredentials))
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	db, err := pgxpool.New(ctx, opts.databaseURL)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		err = db.Ping(ctx)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			_ = conn.Close()
			db.Close()
			return nil, fmt.Errorf("connect Postgres: %w", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	return &harness{opts: opts, client: apiv1.NewSchedulerServiceClient(conn), conn: conn, db: db}, nil
}

func (h *harness) close() {
	h.db.Close()
	_ = h.conn.Close()
}

func authCtx(ctx context.Context, token string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
}

func (h *harness) provisionTenants(ctx context.Context) error {
	h.tenants = nil
	for i := 0; i < h.opts.tenants; i++ {
		name := fmt.Sprintf("%s-t%d", h.opts.runID, i)
		rpcCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		resp, err := h.client.CreateTenant(authCtx(rpcCtx, h.opts.adminToken), &apiv1.CreateTenantRequest{
			Name: name, MaxInFlight: int32(h.opts.maxInFlight),
		})
		cancel()
		if err != nil {
			return fmt.Errorf("create tenant %d: %w", i, err)
		}
		h.tenants = append(h.tenants, tenantCred{id: resp.GetTenant().GetId(), key: resp.GetApiKey(), name: name})
	}
	return nil
}

func (h *harness) tenantIDs() []string {
	ids := make([]string, len(h.tenants))
	for i, tenant := range h.tenants {
		ids[i] = tenant.id
	}
	return ids
}

func (h *harness) submitLogical(ctx context.Context, seq int64, retry bool, jobName string) (string, time.Time, error) {
	tenant := h.tenants[int(seq%int64(len(h.tenants)))]
	key := fmt.Sprintf("%s-%08d", h.opts.runID, seq)
	payload := []byte(fmt.Sprintf(`{"run":%q,"seq":%d}`, h.opts.runID, seq))
	req := &apiv1.SubmitJobRequest{
		TenantId: tenant.id, Name: jobName, Payload: payload,
		Priority:    apiv1.JobPriority_JOB_PRIORITY_DEFAULT,
		MaxAttempts: 3, IdempotencyKey: key, TimeoutMs: 30000,
	}
	deadline := time.Now().Add(25 * time.Second)
	var lastErr error
	attempts := 0
	for {
		attempts++
		rpcCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		resp, err := h.client.SubmitJob(authCtx(rpcCtx, tenant.key), req)
		cancel()
		if err == nil {
			acceptedAt := time.Now().UTC()
			obs := &submissionObs{Key: key, JobID: resp.GetJob().GetId(), TenantID: tenant.id, AcceptedAt: acceptedAt, Attempts: attempts}
			h.observations.Store(key, obs)
			return obs.JobID, acceptedAt, nil
		}
		lastErr = err
		h.submitRPCErrors.Add(1)
		if !retry || time.Now().After(deadline) {
			h.observations.Store(key, &submissionObs{Key: key, TenantID: tenant.id, Attempts: attempts, Err: err.Error()})
			return "", time.Time{}, err
		}
		select {
		case <-ctx.Done():
			h.observations.Store(key, &submissionObs{Key: key, TenantID: tenant.id, Attempts: attempts, Err: ctx.Err().Error()})
			return "", time.Time{}, ctx.Err()
		case <-time.After(150 * time.Millisecond):
		}
		_ = lastErr
	}
}

func (h *harness) submitBatchAsync(ctx context.Context, total, workers int, retry bool, jobName string) *sync.WaitGroup {
	var seq atomic.Int64
	wg := &sync.WaitGroup{}
	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				n := seq.Add(1) - 1
				if n >= int64(total) {
					return
				}
				h.offered.Add(1)
				_, _, err := h.submitLogical(ctx, n, retry, jobName)
				if err != nil {
					h.submitFailures.Add(1)
				} else {
					h.accepted.Add(1)
				}
			}
		}()
	}
	return wg
}

func (h *harness) countTerminal(ctx context.Context) (int64, error) {
	var n int64
	err := h.db.QueryRow(ctx, `SELECT count(*) FROM jobs
		WHERE tenant_id = ANY($1::uuid[]) AND status IN ('succeeded','dead','cancelled')`, h.tenantIDs()).Scan(&n)
	return n, err
}

func (h *harness) countNonTerminal(ctx context.Context) (int64, error) {
	var n int64
	err := h.db.QueryRow(ctx, `SELECT count(*) FROM jobs
		WHERE tenant_id = ANY($1::uuid[]) AND status NOT IN ('succeeded','dead','cancelled')`, h.tenantIDs()).Scan(&n)
	return n, err
}

func (h *harness) runningEvents(ctx context.Context) (int64, error) {
	var n int64
	err := h.db.QueryRow(ctx, `SELECT count(*) FROM job_events e JOIN jobs j ON j.id=e.job_id
		WHERE j.tenant_id = ANY($1::uuid[]) AND e.from_status='pending' AND e.to_status='running'`, h.tenantIDs()).Scan(&n)
	return n, err
}

func (h *harness) runningJobs(ctx context.Context) ([]string, error) {
	rows, err := h.db.Query(ctx, `SELECT id::text FROM jobs
		WHERE tenant_id = ANY($1::uuid[]) AND status='running' ORDER BY id`, h.tenantIDs())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

type runningJobLease struct {
	ID             string    `json:"id"`
	LeaseExpiresAt time.Time `json:"lease_expires_at"`
	HasLease       bool      `json:"has_lease"`
}

func (h *harness) runningJobsWithLeases(ctx context.Context) ([]runningJobLease, error) {
	rows, err := h.db.Query(ctx, `SELECT id::text, lease_expires_at FROM jobs
		WHERE tenant_id = ANY($1::uuid[]) AND status='running' ORDER BY id`, h.tenantIDs())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []runningJobLease
	for rows.Next() {
		var job runningJobLease
		var expires *time.Time
		if err := rows.Scan(&job.ID, &expires); err != nil {
			return nil, err
		}
		if expires != nil {
			job.LeaseExpiresAt = *expires
			job.HasLease = true
		}
		out = append(out, job)
	}
	return out, rows.Err()
}

func (h *harness) waitDrain(ctx context.Context, timeout time.Duration) (bool, int64, error) {
	deadline := time.Now().Add(timeout)
	var last int64
	for {
		n, err := h.countNonTerminal(ctx)
		if err == nil {
			last = n
			if n == 0 {
				return true, 0, nil
			}
		}
		if time.Now().After(deadline) {
			return false, last, err
		}
		select {
		case <-ctx.Done():
			return false, last, ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func (h *harness) waitRunningEvents(ctx context.Context, minimum int64, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		n, err := h.runningEvents(ctx)
		if err == nil && n >= minimum {
			return nil
		}
		if time.Now().After(deadline) {
			if err != nil {
				return err
			}
			return fmt.Errorf("only %d running events after %s", n, timeout)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func (h *harness) extract(ctx context.Context) (*runData, error) {
	data := &runData{jobs: make(map[string]*jobRow), events: make(map[string][]eventRow)}
	rows, err := h.db.Query(ctx, `SELECT id::text, tenant_id::text, created_at, updated_at, dispatched_at,
		status, attempt_count, max_attempts, fencing_token
		FROM jobs WHERE tenant_id = ANY($1::uuid[]) ORDER BY created_at, id`, h.tenantIDs())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		j := &jobRow{}
		if err := rows.Scan(&j.ID, &j.TenantID, &j.CreatedAt, &j.UpdatedAt, &j.DispatchedAt,
			&j.Status, &j.AttemptCount, &j.MaxAttempts, &j.FencingToken); err != nil {
			return nil, err
		}
		data.jobs[j.ID] = j
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	h.observations.Range(func(_, value any) bool {
		obs := value.(*submissionObs)
		if obs.JobID != "" {
			if j := data.jobs[obs.JobID]; j != nil {
				j.SubmitLocal = obs.AcceptedAt
				j.SubmitKey = obs.Key
			}
		}
		return true
	})

	eventRows, err := h.db.Query(ctx, `SELECT e.job_id::text, e.from_status, e.to_status, e.occurred_at,
		COALESCE(e.worker_id,''), COALESCE(e.error_message,'')
		FROM job_events e JOIN jobs j ON j.id=e.job_id
		WHERE j.tenant_id = ANY($1::uuid[])
		ORDER BY e.job_id, e.occurred_at, e.id`, h.tenantIDs())
	if err != nil {
		return nil, err
	}
	defer eventRows.Close()
	for eventRows.Next() {
		var ev eventRow
		if err := eventRows.Scan(&ev.JobID, &ev.From, &ev.To, &ev.OccurredAt, &ev.WorkerID, &ev.Message); err != nil {
			return nil, err
		}
		data.events[ev.JobID] = append(data.events[ev.JobID], ev)
	}
	if err := eventRows.Err(); err != nil {
		return nil, err
	}

	for id, events := range data.events {
		j := data.jobs[id]
		if j == nil {
			continue
		}
		for _, ev := range events {
			if ev.From == "pending" && ev.To == "running" {
				j.RunningEvents++
				if j.ClaimedAt == nil {
					t := ev.OccurredAt
					j.ClaimedAt = &t
				}
			}
			if executionCompletion(ev) && j.CompletionAt == nil {
				t := ev.OccurredAt
				j.CompletionAt = &t
			}
			if terminalStatus(ev.To) {
				j.TerminalEvent++
				if j.TerminalAt == nil {
					t := ev.OccurredAt
					j.TerminalAt = &t
				}
			}
		}
	}
	return data, nil
}

func terminalStatus(status string) bool {
	return status == "succeeded" || status == "dead" || status == "cancelled"
}

func executionCompletion(ev eventRow) bool {
	return ev.From == "running" && (ev.To == "succeeded" || ev.To == "failed") && !strings.Contains(ev.Message, "lease expired")
}

func writeCSV(path string, header []string, rows [][]string) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	w := csv.NewWriter(f)
	if err := w.Write(header); err != nil {
		return err
	}
	for _, row := range rows {
		if err := w.Write(row); err != nil {
			return err
		}
	}
	w.Flush()
	return w.Error()
}

func formatTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339Nano)
}

func formatTimePtr(t *time.Time) string {
	if t == nil {
		return ""
	}
	return formatTime(*t)
}

func writeRawCSVs(dir string, data *runData) error {
	ids := make([]string, 0, len(data.jobs))
	for id := range data.jobs {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	jobRows := make([][]string, 0, len(ids))
	for _, id := range ids {
		j := data.jobs[id]
		jobRows = append(jobRows, []string{
			j.ID, j.TenantID, j.SubmitKey, formatTime(j.CreatedAt), formatTime(j.SubmitLocal), formatTimePtr(j.DispatchedAt),
			formatTimePtr(j.ClaimedAt), formatTimePtr(j.CompletionAt), formatTimePtr(j.TerminalAt), j.Status,
			strconv.Itoa(j.AttemptCount), strconv.Itoa(j.MaxAttempts), strconv.FormatInt(j.FencingToken, 10),
			strconv.Itoa(j.RunningEvents), strconv.Itoa(j.TerminalEvent),
		})
	}
	if err := writeCSV(filepath.Join(dir, "jobs.csv"), []string{
		"job_id", "tenant_id", "submission_key", "db_created_at", "submit_accepted_at_local", "dispatched_at",
		"worker_claim_committed_at", "completion_committed_at", "terminal_at", "final_status",
		"attempt_count", "max_attempts", "fencing_token", "running_events", "terminal_events",
	}, jobRows); err != nil {
		return err
	}
	eventRows := make([][]string, 0)
	for _, id := range ids {
		for _, ev := range data.events[id] {
			eventRows = append(eventRows, []string{id, ev.From, ev.To, formatTime(ev.OccurredAt), ev.WorkerID, ev.Message})
		}
	}
	return writeCSV(filepath.Join(dir, "events.csv"), []string{"job_id", "from_status", "to_status", "occurred_at", "worker_id", "message"}, eventRows)
}

func percentile(values []float64, p float64) float64 {
	if len(values) == 0 {
		return 0
	}
	sort.Float64s(values)
	idx := int((p / 100 * float64(len(values))) + 0.999999)
	if idx < 1 {
		idx = 1
	}
	if idx > len(values) {
		idx = len(values)
	}
	return values[idx-1]
}

func analyze(data *runData, h *harness, windowStart, windowEnd time.Time, useWindow bool) analysis {
	a := analysis{JobsInDB: len(data.jobs), LogicalOffered: h.offered.Load(), SubmitAccepted: h.accepted.Load(), SubmitFailures: h.submitFailures.Load(), SubmitRPCErrors: h.submitRPCErrors.Load()}
	dispatch := make([]float64, 0)
	completion := make([]float64, 0)
	for _, j := range data.jobs {
		switch j.Status {
		case "succeeded":
			a.Succeeded++
		case "dead":
			a.Dead++
		case "cancelled":
			a.Cancelled++
		default:
			a.NonTerminalAfterDrain++
		}
		if terminalStatus(j.Status) && j.TerminalEvent == 1 {
			a.JobsTerminalExactlyOnce++
		}
		if j.TerminalEvent > 1 {
			a.DuplicateTerminalJobs++
		}
		a.RunningEvents += j.RunningEvents
		a.TerminalEvents += j.TerminalEvent
		inWindow := !useWindow || (!j.CreatedAt.Before(windowStart) && j.CreatedAt.Before(windowEnd))
		if inWindow && j.ClaimedAt != nil {
			dispatch = append(dispatch, float64(j.ClaimedAt.Sub(j.CreatedAt))/float64(time.Millisecond))
		}
		if inWindow && j.CompletionAt != nil {
			completion = append(completion, float64(j.CompletionAt.Sub(j.CreatedAt))/float64(time.Millisecond))
		}
	}
	if useWindow {
		for _, events := range data.events {
			for _, ev := range events {
				if ev.OccurredAt.Before(windowStart) || !ev.OccurredAt.Before(windowEnd) || ev.From != "running" {
					continue
				}
				if ev.To == "succeeded" {
					a.SucceededInWindow++
				} else if ev.To == "failed" {
					a.FailedCompletionsInWindow++
				}
			}
		}
		seconds := windowEnd.Sub(windowStart).Seconds()
		if seconds > 0 {
			a.ThroughputJobsPerSecond = float64(a.SucceededInWindow) / seconds
		}
	}
	a.DispatchP50MS = percentile(append([]float64(nil), dispatch...), 50)
	a.DispatchP99MS = percentile(append([]float64(nil), dispatch...), 99)
	a.DispatchSamples = len(dispatch)
	a.CompletionP50MS = percentile(append([]float64(nil), completion...), 50)
	a.CompletionP99MS = percentile(append([]float64(nil), completion...), 99)
	a.CompletionSamples = len(completion)
	return a
}

func writeSummary(dir string, summary map[string]any) error {
	b, err := json.MarshalIndent(summary, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "summary.json"), append(b, '\n'), 0o644)
}

func baseSummary(h *harness, mode string, a analysis) map[string]any {
	return map[string]any{
		"mode":   mode,
		"run_id": h.opts.runID,
		"configuration": map[string]any{
			"scheduler_replicas":     1,
			"workers":                1,
			"worker_max_concurrency": 100,
			"tenants":                h.opts.tenants,
			"tenant_max_in_flight":   h.opts.maxInFlight,
			"submit_goroutines":      h.opts.submitters,
			"batch_size":             h.opts.batch,
			"lease_ttl":              "5s",
			"reaper_interval":        "1s",
			"target_outstanding":     h.opts.targetOutstanding,
			"plaintext_grpc":         h.opts.insecure,
		},
		"analysis":   a,
		"tenant_ids": h.tenantIDs(),
		"notes": []string{
			"worker_claim_committed_at is the first pending->running audit event",
			"completion_committed_at is the first running->succeeded/failed audit event, excluding lease-expiry reaper transitions",
			"all timestamps are UTC; database creation timestamps and scheduler audit timestamps share the host clock",
		},
	}
}

func (h *harness) finishRun(dir, mode string, a analysis, extra map[string]any) error {
	summary := baseSummary(h, mode, a)
	for key, value := range extra {
		summary[key] = value
	}
	return writeSummary(dir, summary)
}

func (h *harness) runSmoke(dir string) error {
	ctx := context.Background()
	wg := h.submitBatchAsync(ctx, 20, 4, true, jobNoop)
	wg.Wait()
	drained, remaining, err := h.waitDrain(ctx, 30*time.Second)
	if err != nil {
		return err
	}
	data, err := h.extract(ctx)
	if err != nil {
		return err
	}
	if err := writeRawCSVs(dir, data); err != nil {
		return err
	}
	a := analyze(data, h, time.Time{}, time.Time{}, false)
	fmt.Printf("smoke: drained=%v remaining=%d jobs=%d succeeded=%d\n", drained, remaining, a.JobsInDB, a.Succeeded)
	return h.finishRun(dir, "smoke", a, map[string]any{"drained": drained, "non_terminal_remaining": remaining})
}

func (h *harness) runThroughput(dir string) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stop := atomic.Bool{}
	var seq atomic.Int64
	wg := &sync.WaitGroup{}
	for worker := 0; worker < h.opts.submitters; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				outstanding := h.offered.Load() - h.submitFailures.Load() - h.terminalCount.Load()
				if outstanding >= int64(h.opts.targetOutstanding) {
					time.Sleep(5 * time.Millisecond)
					continue
				}
				n := seq.Add(1)
				h.offered.Add(1)
				_, _, err := h.submitLogical(ctx, n, false, jobNoop)
				if err != nil {
					h.submitFailures.Add(1)
					time.Sleep(20 * time.Millisecond)
				} else {
					h.accepted.Add(1)
				}
			}
		}()
	}
	pollerStop := make(chan struct{})
	pollerDone := make(chan struct{})
	go func() {
		defer close(pollerDone)
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			if n, err := h.countTerminal(ctx); err == nil {
				h.terminalCount.Store(n)
			}
			select {
			case <-pollerStop:
				return
			case <-ticker.C:
			}
		}
	}()
	targetDeadline := time.Now().Add(30 * time.Second)
	for {
		outstanding := h.offered.Load() - h.submitFailures.Load() - h.terminalCount.Load()
		if outstanding >= int64(h.opts.targetOutstanding*8/10) {
			break
		}
		if time.Now().After(targetDeadline) {
			stop.Store(true)
			return fmt.Errorf("backlog did not form: outstanding=%d target=%d", outstanding, h.opts.targetOutstanding)
		}
		time.Sleep(50 * time.Millisecond)
	}
	time.Sleep(h.opts.warmup)
	measureStart := time.Now().UTC()
	time.Sleep(h.opts.duration)
	measureEnd := time.Now().UTC()
	stop.Store(true)
	wg.Wait()
	close(pollerStop)
	<-pollerDone
	cancel()

	drainCtx := context.Background()
	drained, remaining, err := h.waitDrain(drainCtx, 120*time.Second)
	if err != nil {
		return err
	}
	data, err := h.extract(drainCtx)
	if err != nil {
		return err
	}
	if err := writeRawCSVs(dir, data); err != nil {
		return err
	}
	a := analyze(data, h, measureStart, measureEnd, true)
	fmt.Printf("throughput run %s: %.3f jobs/s, dispatch p50/p99 %.2f/%.2f ms, drained=%v remaining=%d submit_errors=%d\n",
		h.opts.runID, a.ThroughputJobsPerSecond, a.DispatchP50MS, a.DispatchP99MS, drained, remaining, a.SubmitFailures)
	return h.finishRun(dir, "throughput", a, map[string]any{
		"measurement_start":      measureStart,
		"measurement_end":        measureEnd,
		"measurement_seconds":    h.opts.duration.Seconds(),
		"drained":                drained,
		"non_terminal_remaining": remaining,
	})
}

func (h *harness) runLatency(dir string) error {
	if h.opts.rate <= 0 {
		return errors.New("rate must be positive")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	arrivalCapacity := int(h.opts.rate*(h.opts.warmup+h.opts.duration).Seconds()) + h.opts.submitters + 1024
	sequences := make(chan int64, arrivalCapacity)
	wg := &sync.WaitGroup{}
	for worker := 0; worker < h.opts.submitters; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for n := range sequences {
				h.offered.Add(1)
				_, _, err := h.submitLogical(ctx, n, false, jobNoop)
				if err != nil {
					h.submitFailures.Add(1)
				} else {
					h.accepted.Add(1)
				}
			}
		}()
	}
	interval := time.Duration(float64(time.Second) / h.opts.rate)
	if interval <= 0 {
		interval = time.Nanosecond
	}
	productionStart := time.Now().UTC()
	measureStart := productionStart.Add(h.opts.warmup)
	measureEnd := measureStart.Add(h.opts.duration)
	producerDone := make(chan struct{})
	go func() {
		defer close(producerDone)
		defer close(sequences)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		var seq int64
		for {
			select {
			case <-ticker.C:
				if !time.Now().UTC().Before(measureEnd) {
					return
				}
				sequences <- seq
				seq++
			case <-ctx.Done():
				return
			}
		}
	}()
	<-producerDone
	wg.Wait()

	drainCtx := context.Background()
	drained, remaining, err := h.waitDrain(drainCtx, 120*time.Second)
	if err != nil {
		return err
	}
	data, err := h.extract(drainCtx)
	if err != nil {
		return err
	}
	if err := writeRawCSVs(dir, data); err != nil {
		return err
	}
	a := analyze(data, h, measureStart, measureEnd, true)
	createdInWindow := 0
	for _, j := range data.jobs {
		if !j.CreatedAt.Before(measureStart) && j.CreatedAt.Before(measureEnd) {
			createdInWindow++
		}
	}
	actualRate := float64(createdInWindow) / h.opts.duration.Seconds()
	fmt.Printf("latency run %s: offered %.3f jobs/s, dispatch p50/p99 %.2f/%.2f ms, drained=%v remaining=%d submit_errors=%d\n",
		h.opts.runID, actualRate, a.DispatchP50MS, a.DispatchP99MS, drained, remaining, a.SubmitFailures)
	return h.finishRun(dir, "latency", a, map[string]any{
		"measurement_start":                       measureStart,
		"measurement_end":                         measureEnd,
		"measurement_seconds":                     h.opts.duration.Seconds(),
		"configured_offered_rate_jobs_per_second": h.opts.rate,
		"actual_accepted_rate_jobs_per_second":    actualRate,
		"accepted_jobs_created_in_window":         createdInWindow,
		"drained":                                 drained,
		"non_terminal_remaining":                  remaining,
	})
}

func composeCmd(ctx context.Context, composeDir string, args ...string) (string, error) {
	all := append([]string{"compose", "-f", "docker-compose.yml", "-f", "benchmark.compose.yml"}, args...)
	cmd := exec.CommandContext(ctx, "docker", all...)
	cmd.Dir = composeDir
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func waitHTTPReady(url string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	client := &http.Client{Timeout: 500 * time.Millisecond}
	for {
		resp, err := client.Get(url)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode >= 200 && resp.StatusCode < 300 {
				return nil
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s did not become ready within %s", url, timeout)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func killWorker(ctx context.Context, composeDir string) (time.Time, time.Time, string, error) {
	idOut, err := composeCmd(ctx, composeDir, "ps", "-q", "worker")
	if err != nil {
		return time.Time{}, time.Time{}, idOut, err
	}
	id := strings.TrimSpace(idOut)
	if id == "" {
		return time.Time{}, time.Time{}, "", errors.New("worker container not found")
	}
	start := time.Now().UTC()
	cmd := exec.CommandContext(ctx, "docker", "kill", "-s", "SIGKILL", id)
	out, err := cmd.CombinedOutput()
	end := time.Now().UTC()
	return start, end, string(out), err
}

func (h *harness) restartWorkerAfterKill(ctx context.Context) error {
	out, err := composeCmd(ctx, h.opts.composeDir, "start", "worker")
	if err != nil {
		upOut, upErr := composeCmd(ctx, h.opts.composeDir, "up", "-d", "--no-deps", "worker")
		if upErr != nil {
			return fmt.Errorf("restart worker: start failed: %v (%s); up failed: %v (%s)", err, strings.TrimSpace(out), upErr, strings.TrimSpace(upOut))
		}
	}
	return waitHTTPReady("http://127.0.0.1:9091/readyz", 30*time.Second)
}

func (h *harness) runChaos(dir string) error {
	ctx := context.Background()
	runStart := time.Now().UTC()
	wg := h.submitBatchAsync(ctx, h.opts.batch, h.opts.submitters, true, jobHold)
	if err := h.waitRunningEvents(ctx, 3, 45*time.Second); err != nil {
		return err
	}
	killStartTimes := make([]time.Time, 0, h.opts.kills)
	killEndTimes := make([]time.Time, 0, h.opts.kills)
	runningAtKill := make([]int, 0, h.opts.kills)
	postKillRunning := make([]int, 0, h.opts.kills)
	leaseSnapshots := make([]runningJobLease, 0)
	killErrors := make([]string, 0)
	for round := 0; round < h.opts.kills; round++ {
		baseline, _ := h.runningEvents(ctx)
		runningBeforeKill, _ := h.runningJobsWithLeases(ctx)
		killStart, killEnd, out, err := killWorker(ctx, h.opts.composeDir)
		if err != nil {
			killErrors = append(killErrors, fmt.Sprintf("kill %d: %v: %s", round+1, err, strings.TrimSpace(out)))
		}
		killStartTimes = append(killStartTimes, killStart)
		killEndTimes = append(killEndTimes, killEnd)
		runningAtKill = append(runningAtKill, len(runningBeforeKill))
		time.Sleep(100 * time.Millisecond)
		postKillLeaseSnapshot, _ := h.runningJobsWithLeases(ctx)
		leaseSnapshots = append(leaseSnapshots, postKillLeaseSnapshot...)
		postKillRunning = append(postKillRunning, len(postKillLeaseSnapshot))
		time.Sleep(200 * time.Millisecond)
		if err := h.restartWorkerAfterKill(ctx); err != nil {
			killErrors = append(killErrors, fmt.Sprintf("restart %d: %v", round+1, err))
		}
		if round+1 < h.opts.kills {
			deadline := time.Now().Add(45 * time.Second)
			for {
				n, _ := h.runningEvents(ctx)
				if n >= baseline+3 {
					break
				}
				if time.Now().After(deadline) {
					killErrors = append(killErrors, fmt.Sprintf("round %d: execution did not resume before next kill", round+1))
					break
				}
				time.Sleep(50 * time.Millisecond)
			}
		}
	}
	wg.Wait()
	drained, remaining, err := h.waitDrain(ctx, 240*time.Second)
	if err != nil {
		return err
	}
	data, err := h.extract(ctx)
	if err != nil {
		return err
	}
	if err := writeRawCSVs(dir, data); err != nil {
		return err
	}
	a := analyze(data, h, time.Time{}, time.Time{}, false)
	recovery := analyzeLeaseRecovery(data)
	exactRecovery := analyzeLeaseExpiryRecovery(data, leaseSnapshots)
	duplicateAttempts, duplicatedPairs, logErr := h.duplicateExecutions(runStart, dir)
	fmt.Printf("chaos run %s: terminal_exactly_once=%d/%d lost=%d duplicate_attempts=%d lease_recovery_p50=%.2fms drained=%v remaining=%d\n",
		h.opts.runID, a.JobsTerminalExactlyOnce, a.JobsInDB, a.NonTerminalAfterDrain, duplicateAttempts, exactRecovery.ReclaimP50MS, drained, remaining)
	extra := map[string]any{
		"drained":                                      drained,
		"non_terminal_remaining":                       remaining,
		"kill_command_started_times":                   killStartTimes,
		"kill_signal_returned_times":                   killEndTimes,
		"lease_snapshots":                              leaseSnapshots,
		"running_jobs_immediately_before_each_sigkill": runningAtKill,
		"running_jobs_snapshotted_100ms_after_sigkill": postKillRunning,
		"kill_or_restart_errors":                       killErrors,
		"lease_recovery":                               exactRecovery,
		"lease_expiry_audit_event_to_reclaim":          recovery,
		"duplicate_execution_attempts_in_worker_logs":  duplicateAttempts,
		"duplicated_job_attempt_pairs_in_worker_logs":  duplicatedPairs,
		"handler": jobHold + " (100ms controlled hold so SIGKILL intersects execution)",
	}
	if logErr != nil {
		extra["worker_log_error"] = logErr.Error()
	}
	return h.finishRun(dir, "chaos", a, extra)
}

type leaseRecoveryAnalysis struct {
	LeaseExpiredEvents       int     `json:"lease_expired_events"`
	JobsWithExpiredLease     int     `json:"jobs_with_expired_lease"`
	ReclaimedAttempts        int     `json:"reclaimed_attempts"`
	ReclaimP50MS             float64 `json:"reclaim_after_expiry_p50_ms"`
	ReclaimP99MS             float64 `json:"reclaim_after_expiry_p99_ms"`
	TerminalAfterExpiryP50MS float64 `json:"terminal_after_expiry_p50_ms"`
	TerminalAfterExpiryP99MS float64 `json:"terminal_after_expiry_p99_ms"`
}

func analyzeLeaseRecovery(data *runData) leaseRecoveryAnalysis {
	reclaim := make([]float64, 0)
	terminal := make([]float64, 0)
	jobsWithExpiry := 0
	expiredEvents := 0
	for _, events := range data.events {
		jobHadExpiry := false
		for i, ev := range events {
			if ev.From != "running" || ev.To != "failed" || !strings.Contains(ev.Message, "lease expired") {
				continue
			}
			expiredEvents++
			jobHadExpiry = true
			for j := i + 1; j < len(events); j++ {
				if events[j].From == "pending" && events[j].To == "running" {
					reclaim = append(reclaim, float64(events[j].OccurredAt.Sub(ev.OccurredAt))/float64(time.Millisecond))
					break
				}
			}
			for j := i + 1; j < len(events); j++ {
				if terminalStatus(events[j].To) {
					terminal = append(terminal, float64(events[j].OccurredAt.Sub(ev.OccurredAt))/float64(time.Millisecond))
					break
				}
			}
		}
		if jobHadExpiry {
			jobsWithExpiry++
		}
	}
	return leaseRecoveryAnalysis{
		LeaseExpiredEvents:       expiredEvents,
		JobsWithExpiredLease:     jobsWithExpiry,
		ReclaimedAttempts:        len(reclaim),
		ReclaimP50MS:             percentile(append([]float64(nil), reclaim...), 50),
		ReclaimP99MS:             percentile(append([]float64(nil), reclaim...), 99),
		TerminalAfterExpiryP50MS: percentile(append([]float64(nil), terminal...), 50),
		TerminalAfterExpiryP99MS: percentile(append([]float64(nil), terminal...), 99),
	}
}

func analyzeLeaseExpiryRecovery(data *runData, snapshots []runningJobLease) leaseRecoveryAnalysis {
	reclaim := make([]float64, 0)
	terminal := make([]float64, 0)
	jobsWithExpiry := make(map[string]bool)
	seenSnapshots := make(map[string]bool)
	expiredLeases := 0
	for _, snap := range snapshots {
		if !snap.HasLease {
			continue
		}
		snapshotKey := snap.ID + "\x00" + snap.LeaseExpiresAt.UTC().Format(time.RFC3339Nano)
		if seenSnapshots[snapshotKey] {
			continue
		}
		seenSnapshots[snapshotKey] = true
		events := data.events[snap.ID]
		expireIndex := -1
		for i, ev := range events {
			if ev.From == "running" && ev.To == "failed" && strings.Contains(ev.Message, "lease expired") &&
				!ev.OccurredAt.Before(snap.LeaseExpiresAt.Add(-100*time.Millisecond)) {
				expireIndex = i
				break
			}
		}
		if expireIndex < 0 {
			continue
		}
		expiredLeases++
		jobsWithExpiry[snap.ID] = true
		for j := expireIndex + 1; j < len(events); j++ {
			if events[j].From == "pending" && events[j].To == "running" {
				reclaim = append(reclaim, float64(events[j].OccurredAt.Sub(snap.LeaseExpiresAt))/float64(time.Millisecond))
				break
			}
		}
		for j := expireIndex + 1; j < len(events); j++ {
			if terminalStatus(events[j].To) {
				terminal = append(terminal, float64(events[j].OccurredAt.Sub(snap.LeaseExpiresAt))/float64(time.Millisecond))
				break
			}
		}
	}
	return leaseRecoveryAnalysis{
		LeaseExpiredEvents:       expiredLeases,
		JobsWithExpiredLease:     len(jobsWithExpiry),
		ReclaimedAttempts:        len(reclaim),
		ReclaimP50MS:             percentile(append([]float64(nil), reclaim...), 50),
		ReclaimP99MS:             percentile(append([]float64(nil), reclaim...), 99),
		TerminalAfterExpiryP50MS: percentile(append([]float64(nil), terminal...), 50),
		TerminalAfterExpiryP99MS: percentile(append([]float64(nil), terminal...), 99),
	}
}

func (h *harness) duplicateExecutions(since time.Time, dir string) (duplicateAttempts int, duplicatedPairs int, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	out, err := composeCmd(ctx, h.opts.composeDir, "logs", "--no-color", "--since", since.Format(time.RFC3339Nano), "worker")
	if err != nil {
		return 0, 0, fmt.Errorf("read worker logs: %w", err)
	}
	_ = os.WriteFile(filepath.Join(dir, "worker.log"), []byte(out), 0o644)
	counts := make(map[string]int)
	for _, line := range strings.Split(out, "\n") {
		idx := strings.Index(line, "| ")
		if idx < 0 {
			continue
		}
		var entry map[string]any
		if json.Unmarshal([]byte(strings.TrimSpace(line[idx+2:])), &entry) != nil {
			continue
		}
		if entry["msg"] != "job started" {
			continue
		}
		key := fmt.Sprintf("%v/%v", entry["job_id"], entry["attempt"])
		counts[key]++
	}
	for _, count := range counts {
		if count > 1 {
			duplicatedPairs++
			duplicateAttempts += count - 1
		}
	}
	return duplicateAttempts, duplicatedPairs, nil
}

func serviceHealth(ctx context.Context, composeDir, service string) (string, error) {
	idOut, err := composeCmd(ctx, composeDir, "ps", "-q", service)
	if err != nil {
		return "", err
	}
	id := strings.TrimSpace(idOut)
	if id == "" {
		return "", errors.New("service container not found")
	}
	cmd := exec.CommandContext(ctx, "docker", "inspect", "-f", "{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}", id)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("inspect %s: %w", service, err)
	}
	return strings.TrimSpace(string(out)), nil
}

func waitServiceHealthy(ctx context.Context, composeDir, service string, timeout time.Duration) (time.Time, error) {
	deadline := time.Now().Add(timeout)
	for {
		health, err := serviceHealth(ctx, composeDir, service)
		if err == nil && health == "healthy" {
			return time.Now().UTC(), nil
		}
		if time.Now().After(deadline) {
			return time.Time{}, fmt.Errorf("%s did not become healthy within %s (last %q, err %v)", service, timeout, health, err)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func (h *harness) waitAcceptedAtLeast(n int64, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		if h.accepted.Load() >= n {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("accepted=%d after %s, wanted %d", h.accepted.Load(), timeout, n)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (h *harness) runBroker(dir string) error {
	ctx := context.Background()
	runStart := time.Now().UTC()
	wg := h.submitBatchAsync(ctx, h.opts.batch, h.opts.submitters, true, jobHold)
	if err := h.waitRunningEvents(ctx, 2, 45*time.Second); err != nil {
		return err
	}
	_ = h.waitAcceptedAtLeast(int64(min(500, h.opts.batch/4)), 30*time.Second)
	inFlightBefore, _ := h.runningJobs(ctx)

	restartStart := time.Now().UTC()
	restartDone := make(chan error, 1)
	go func() {
		out, err := composeCmd(ctx, h.opts.composeDir, "restart", "rabbitmq")
		if err != nil {
			err = fmt.Errorf("%w: %s", err, strings.TrimSpace(out))
		}
		restartDone <- err
	}()
	outageDetected := time.Time{}
	for i := 0; i < 100; i++ {
		health, err := serviceHealth(ctx, h.opts.composeDir, "rabbitmq")
		if err == nil && health != "healthy" {
			outageDetected = time.Now().UTC()
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if outageDetected.IsZero() {
		outageDetected = restartStart
	}
	type probeResult struct {
		id       string
		accepted time.Time
		err      error
	}
	probeCh := make(chan probeResult, 1)
	go func() {
		h.offered.Add(1)
		id, accepted, err := h.submitLogical(ctx, int64(h.opts.batch+100000), true, jobHold)
		if err != nil {
			h.submitFailures.Add(1)
		} else {
			h.accepted.Add(1)
		}
		probeCh <- probeResult{id: id, accepted: accepted, err: err}
	}()
	restartErr := <-restartDone
	if restartErr != nil {
		return fmt.Errorf("restart rabbitmq: %w", restartErr)
	}
	healthyAt, healthErr := waitServiceHealthy(ctx, h.opts.composeDir, "rabbitmq", 90*time.Second)
	if healthErr != nil {
		return fmt.Errorf("rabbitmq did not become healthy: %w", healthErr)
	}
	probe := <-probeCh
	wg.Wait()
	drained, remaining, err := h.waitDrain(ctx, 240*time.Second)
	if err != nil {
		return err
	}
	data, err := h.extract(ctx)
	if err != nil {
		return err
	}
	if err := writeRawCSVs(dir, data); err != nil {
		return err
	}
	a := analyze(data, h, time.Time{}, time.Time{}, false)
	probeCompletion := time.Time{}
	for _, ev := range data.events[probe.id] {
		if executionCompletion(ev) {
			probeCompletion = ev.OccurredAt
			break
		}
	}
	outboxTotal, outboxPublished, err := h.outboxOutageCounts(ctx, restartStart, healthyAt)
	if err != nil {
		return err
	}
	inFlightIncomplete := 0
	for _, id := range inFlightBefore {
		if j := data.jobs[id]; j == nil || !terminalStatus(j.Status) {
			inFlightIncomplete++
		}
	}
	duplicateAttempts, duplicatedPairs, logErr := h.duplicateExecutions(runStart, dir)
	pipelineRecoveryMS := float64(-1)
	if !probeCompletion.IsZero() {
		pipelineRecoveryMS = float64(probeCompletion.Sub(restartStart)) / float64(time.Millisecond)
	}
	fmt.Printf("broker run %s: broker_down=%.2fs pipeline_recovery=%.2fs terminal_exactly_once=%d/%d in_flight_incomplete=%d unpublished_outage_rows=%d duplicates=%d\n",
		h.opts.runID, healthyAt.Sub(restartStart).Seconds(), pipelineRecoveryMS/1000, a.JobsTerminalExactlyOnce, a.JobsInDB,
		inFlightIncomplete, outboxTotal-outboxPublished, duplicateAttempts)
	extra := map[string]any{
		"drained":                                                drained,
		"non_terminal_remaining":                                 remaining,
		"restart_started_at":                                     restartStart,
		"restart_command_error":                                  errorString(restartErr),
		"rabbitmq_healthy_at":                                    healthyAt,
		"rabbitmq_health_error":                                  errorString(healthErr),
		"outage_detected_at":                                     outageDetected,
		"broker_down_seconds_from_restart_start":                 healthyAt.Sub(restartStart).Seconds(),
		"broker_down_seconds_from_detected_outage":               healthyAt.Sub(outageDetected).Seconds(),
		"probe_job_id":                                           probe.id,
		"probe_submit_error":                                     errorString(probe.err),
		"probe_completed_at":                                     probeCompletion,
		"pipeline_recovery_seconds_from_restart_start":           pipelineRecoveryMS / 1000,
		"outbox_rows_created_during_outage":                      outboxTotal,
		"outbox_rows_created_during_outage_eventually_published": outboxPublished,
		"in_flight_at_restart":                                   len(inFlightBefore),
		"in_flight_incomplete_after_drain":                       inFlightIncomplete,
		"duplicate_execution_attempts_in_worker_logs":            duplicateAttempts,
		"duplicated_job_attempt_pairs_in_worker_logs":            duplicatedPairs,
		"handler": jobHold + " (100ms controlled hold so jobs are in flight during restart)",
	}
	if logErr != nil {
		extra["worker_log_error"] = logErr.Error()
	}
	return h.finishRun(dir, "broker", a, extra)
}

func errorString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func (h *harness) outboxOutageCounts(ctx context.Context, start, end time.Time) (int, int, error) {
	var total, published int
	err := h.db.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE o.published)
		FROM job_outbox o JOIN jobs j ON j.id=o.job_id
		WHERE j.tenant_id = ANY($1::uuid[]) AND o.created_at >= $2 AND o.created_at <= $3`,
		h.tenantIDs(), start, end).Scan(&total, &published)
	return total, published, err
}

func (h *harness) runDatabase(dir string) error {
	ctx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	runStart := time.Now().UTC()
	wg := h.submitBatchAsync(ctx, h.opts.batch, h.opts.submitters, true, jobHold)
	if err := h.waitRunningEvents(ctx, 2, 45*time.Second); err != nil {
		return err
	}
	_ = h.waitAcceptedAtLeast(int64(min(500, h.opts.batch/4)), 30*time.Second)
	inFlightBefore, _ := h.runningJobs(ctx)
	pauseStart := time.Now().UTC()
	pauseOut, pauseErr := composeCmd(ctx, h.opts.composeDir, "pause", "postgres")
	if pauseErr != nil {
		return fmt.Errorf("pause postgres: %w: %s", pauseErr, strings.TrimSpace(pauseOut))
	}
	postgresPaused := true
	defer func() {
		if !postgresPaused {
			return
		}
		unpauseCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		out, err := composeCmd(unpauseCtx, h.opts.composeDir, "unpause", "postgres")
		cancel()
		if err != nil {
			fmt.Fprintf(os.Stderr, "benchmark: failed to unpause postgres: %v: %s\n", err, strings.TrimSpace(out))
		}
	}()
	timer := time.NewTimer(h.opts.pause)
	select {
	case <-timer.C:
	case <-ctx.Done():
		timer.Stop()
		return fmt.Errorf("interrupted while postgres was paused: %w", ctx.Err())
	}
	unpauseStart := time.Now().UTC()
	unpauseOut, unpauseErr := composeCmd(ctx, h.opts.composeDir, "unpause", "postgres")
	if unpauseErr != nil {
		return fmt.Errorf("unpause postgres: %w: %s", unpauseErr, strings.TrimSpace(unpauseOut))
	}
	postgresPaused = false
	unpausedAt := time.Now().UTC()
	type probeResult struct {
		id       string
		accepted time.Time
		err      error
	}
	probeCh := make(chan probeResult, 1)
	go func() {
		h.offered.Add(1)
		id, accepted, err := h.submitLogical(ctx, int64(h.opts.batch+100000), true, jobHold)
		if err != nil {
			h.submitFailures.Add(1)
		} else {
			h.accepted.Add(1)
		}
		probeCh <- probeResult{id: id, accepted: accepted, err: err}
	}()
	probe := <-probeCh
	wg.Wait()
	drained, remaining, err := h.waitDrain(ctx, 240*time.Second)
	if err != nil {
		return err
	}
	data, err := h.extract(ctx)
	if err != nil {
		return err
	}
	if err := writeRawCSVs(dir, data); err != nil {
		return err
	}
	a := analyze(data, h, time.Time{}, time.Time{}, false)
	firstCompletion := time.Time{}
	for _, events := range data.events {
		for _, ev := range events {
			if executionCompletion(ev) && !ev.OccurredAt.Before(unpausedAt) {
				if firstCompletion.IsZero() || ev.OccurredAt.Before(firstCompletion) {
					firstCompletion = ev.OccurredAt
				}
			}
		}
	}
	inFlightIncomplete := 0
	for _, id := range inFlightBefore {
		if j := data.jobs[id]; j == nil || !terminalStatus(j.Status) {
			inFlightIncomplete++
		}
	}
	firstAcceptedAfterUnpause := time.Time{}
	h.observations.Range(func(_, value any) bool {
		obs := value.(*submissionObs)
		if !obs.AcceptedAt.IsZero() && !obs.AcceptedAt.Before(unpausedAt) && (firstAcceptedAfterUnpause.IsZero() || obs.AcceptedAt.Before(firstAcceptedAfterUnpause)) {
			firstAcceptedAfterUnpause = obs.AcceptedAt
		}
		return true
	})
	duplicateAttempts, duplicatedPairs, logErr := h.duplicateExecutions(runStart, dir)
	completionRecovery := -1.0
	if !firstCompletion.IsZero() {
		completionRecovery = firstCompletion.Sub(unpausedAt).Seconds()
	}
	submissionRecovery := -1.0
	if !firstAcceptedAfterUnpause.IsZero() {
		submissionRecovery = firstAcceptedAfterUnpause.Sub(unpausedAt).Seconds()
	}
	probeSubmissionRecovery := -1.0
	if !probe.accepted.IsZero() {
		probeSubmissionRecovery = probe.accepted.Sub(unpausedAt).Seconds()
	}
	fmt.Printf("db run %s: completion_recovery=%.3fs submission_recovery=%.3fs terminal_exactly_once=%d/%d in_flight_incomplete=%d submit_errors=%d duplicates=%d\n",
		h.opts.runID, completionRecovery, submissionRecovery, a.JobsTerminalExactlyOnce, a.JobsInDB, inFlightIncomplete, a.SubmitFailures, duplicateAttempts)
	extra := map[string]any{
		"drained":                                         drained,
		"non_terminal_remaining":                          remaining,
		"pause_started_at":                                pauseStart,
		"pause_duration_seconds":                          h.opts.pause.Seconds(),
		"unpause_command_started_at":                      unpauseStart,
		"unpaused_at":                                     unpausedAt,
		"first_completion_after_unpause_at":               firstCompletion,
		"completion_recovery_seconds_after_unpause":       completionRecovery,
		"probe_job_id":                                    probe.id,
		"probe_submit_error":                              errorString(probe.err),
		"first_submission_recovery_seconds_after_unpause": submissionRecovery,
		"probe_submission_recovery_seconds_after_unpause": probeSubmissionRecovery,
		"in_flight_at_pause":                              len(inFlightBefore),
		"in_flight_incomplete_after_drain":                inFlightIncomplete,
		"duplicate_execution_attempts_in_worker_logs":     duplicateAttempts,
		"duplicated_job_attempt_pairs_in_worker_logs":     duplicatedPairs,
		"manual_intervention":                             "none beyond docker compose unpause, which is the controlled restoration action",
		"handler":                                         jobHold + " (100ms controlled hold so jobs are in flight during pause)",
	}
	if logErr != nil {
		extra["worker_log_error"] = logErr.Error()
	}
	return h.finishRun(dir, "db", a, extra)
}
