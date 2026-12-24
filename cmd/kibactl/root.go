package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"
)

type cliOptions struct {
	gateway    string
	token      string
	adminToken string
	output     string
	timeout    time.Duration
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func (o *cliOptions) httpClient() *http.Client {
	return &http.Client{Timeout: o.timeout}
}

func (o *cliOptions) url(path string) string {
	return strings.TrimRight(o.gateway, "/") + path
}

func (o *cliOptions) doJSON(method, path string, body []byte, contentType string, adminAuth bool) ([]byte, int, error) {
	var r io.Reader
	if body != nil {
		r = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, o.url(path), r)
	if err != nil {
		return nil, 0, err
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if adminAuth {
		if o.adminToken != "" {
			req.Header.Set("Authorization", "Bearer "+o.adminToken)
		}
	} else if o.token != "" {
		req.Header.Set("Authorization", "Bearer "+o.token)
	}
	resp, err := o.httpClient().Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return nil, resp.StatusCode, err
	}
	return data, resp.StatusCode, nil
}

func newRootCmd() *cobra.Command {
	opts := &cliOptions{}
	cmd := &cobra.Command{
		Use:           "kibactl",
		Short:         "CLI for querying, ingesting, and operating Kiba OLAP clusters",
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	defaultToken := envOr("KIBA_TOKEN", os.Getenv("KIBA_API_KEY"))
	cmd.PersistentFlags().StringVar(&opts.gateway, "gateway", envOr("KIBA_GATEWAY", "http://127.0.0.1:8080"), "Kiba gateway base URL (env KIBA_GATEWAY)")
	cmd.PersistentFlags().StringVar(&opts.token, "token", defaultToken, "Bearer/API key token for ingest, query, status, fields, and tail (env KIBA_TOKEN or KIBA_API_KEY)")
	cmd.PersistentFlags().StringVar(&opts.adminToken, "admin-token", os.Getenv("KIBA_ADMIN_TOKEN"), "Bearer token for /v1/admin/* endpoints (env KIBA_ADMIN_TOKEN)")
	cmd.PersistentFlags().StringVarP(&opts.output, "output", "o", "table", "Output format: table | json")
	cmd.PersistentFlags().DurationVar(&opts.timeout, "timeout", 30*time.Second, "HTTP request timeout")

	cmd.AddCommand(
		newQueryCmd(opts),
		newStatusCmd(opts),
		newFieldsCmd(opts),
		newTailCmd(opts),
		newIngestCmd(opts),
		newAdminCmd(opts),
	)
	return cmd
}

func newQueryCmd(opts *cliOptions) *cobra.Command {
	var nowNS int64
	cmd := &cobra.Command{
		Use:   "query <kql>",
		Short: "Execute a KQL query against the Kiba gateway",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			payload, err := json.Marshal(map[string]any{
				"dsl":    args[0],
				"now_ns": nowNS,
			})
			if err != nil {
				return err
			}
			data, code, err := opts.doJSON(http.MethodPost, "/v1/query", payload, "application/json", false)
			if err != nil {
				return err
			}
			if code < 200 || code >= 300 {
				return fmt.Errorf("query failed (HTTP %d): %s", code, strings.TrimSpace(string(data)))
			}
			if opts.output == "json" {
				_, _ = cmd.OutOrStdout().Write(append(bytes.TrimSpace(data), '\n'))
				return nil
			}
			return printQueryTable(cmd.OutOrStdout(), data)
		},
	}
	cmd.Flags().Int64Var(&nowNS, "now-ns", 0, "Optional reference timestamp in Unix nanoseconds")
	return cmd
}

func printQueryTable(out io.Writer, raw []byte) error {
	var qr struct {
		Mode        string           `json:"mode"`
		MatchedRows uint64           `json:"matched_rows"`
		Columns     []string         `json:"columns"`
		Rows        []map[string]any `json:"rows"`
		Stats       struct {
			SegmentsScanned uint64 `json:"segments_scanned"`
			GranulesScanned uint64 `json:"granules_scanned"`
			GranulesPruned  uint64 `json:"granules_pruned"`
			ElapsedNS       uint64 `json:"elapsed_ns"`
		} `json:"stats"`
	}
	if err := json.Unmarshal(raw, &qr); err != nil {
		return err
	}
	if len(qr.Rows) == 0 {
		fmt.Fprintf(out, "matched_rows: %d\n", qr.MatchedRows)
	} else {
		cols := qr.Columns
		if len(cols) == 0 {
			seen := map[string]bool{}
			for _, row := range qr.Rows {
				for k := range row {
					if !seen[k] {
						seen[k] = true
						cols = append(cols, k)
					}
				}
			}
			sort.Strings(cols)
		}
		tw := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, strings.Join(cols, "\t"))
		for _, row := range qr.Rows {
			vals := make([]string, len(cols))
			for i, c := range cols {
				if v, ok := row[c]; ok && v != nil {
					vals[i] = fmt.Sprintf("%v", v)
				}
			}
			fmt.Fprintln(tw, strings.Join(vals, "\t"))
		}
		_ = tw.Flush()
	}
	fmt.Fprintf(out, "\n-- matched=%d segs=%d granules=%d pruned=%d elapsed=%.2fms\n",
		qr.MatchedRows, qr.Stats.SegmentsScanned, qr.Stats.GranulesScanned,
		qr.Stats.GranulesPruned, float64(qr.Stats.ElapsedNS)/1e6)
	return nil
}

func newStatusCmd(opts *cliOptions) *cobra.Command {
	return &cobra.Command{
		Use:   "status",
		Short: "Display cluster health, replication factor, and shard telemetry",
		RunE: func(cmd *cobra.Command, _ []string) error {
			data, code, err := opts.doJSON(http.MethodGet, "/v1/ui/status", nil, "", false)
			if err != nil {
				return err
			}
			if code < 200 || code >= 300 {
				return fmt.Errorf("status failed (HTTP %d): %s", code, strings.TrimSpace(string(data)))
			}
			if opts.output == "json" {
				_, _ = cmd.OutOrStdout().Write(append(bytes.TrimSpace(data), '\n'))
				return nil
			}
			var st struct {
				Status            string `json:"status"`
				Readonly          bool   `json:"readonly"`
				ReplicationFactor int    `json:"replication_factor"`
				Shards            []struct {
					Index    int     `json:"index"`
					Addr     string  `json:"addr"`
					Healthy  bool    `json:"healthy"`
					RTTMS    float64 `json:"rtt_ms"`
					Segments uint64  `json:"segments"`
					Rows     uint64  `json:"rows"`
					Bytes    uint64  `json:"bytes"`
					Error    string  `json:"error"`
				} `json:"shards"`
			}
			if err := json.Unmarshal(data, &st); err != nil {
				return err
			}
			out := cmd.OutOrStdout()
			fmt.Fprintf(out, "status=%s  rf=%d  readonly=%v  shards=%d\n", st.Status, st.ReplicationFactor, st.Readonly, len(st.Shards))
			tw := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
			fmt.Fprintln(tw, "SHARD\tADDR\tHEALTHY\tROWS\tSEGMENTS\tBYTES\tRTT_MS\tERROR")
			for _, s := range st.Shards {
				fmt.Fprintf(tw, "%d\t%s\t%v\t%d\t%d\t%d\t%.2f\t%s\n",
					s.Index, s.Addr, s.Healthy, s.Rows, s.Segments, s.Bytes, s.RTTMS, s.Error)
			}
			return tw.Flush()
		},
	}
}

func newFieldsCmd(opts *cliOptions) *cobra.Command {
	return &cobra.Command{
		Use:   "fields",
		Short: "List observed fields, types, document counts, and sample values",
		RunE: func(cmd *cobra.Command, _ []string) error {
			data, code, err := opts.doJSON(http.MethodGet, "/v1/fields", nil, "", false)
			if err != nil {
				return err
			}
			if code < 200 || code >= 300 {
				return fmt.Errorf("fields failed (HTTP %d): %s", code, strings.TrimSpace(string(data)))
			}
			if opts.output == "json" {
				_, _ = cmd.OutOrStdout().Write(append(bytes.TrimSpace(data), '\n'))
				return nil
			}
			var resp struct {
				Fields []struct {
					Name         string   `json:"name"`
					Types        []string `json:"types"`
					SegmentCount uint32   `json:"segment_count"`
					DocCount     uint64   `json:"doc_count"`
					Samples      []string `json:"samples"`
				} `json:"fields"`
			}
			if err := json.Unmarshal(data, &resp); err != nil {
				return err
			}
			tw := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
			fmt.Fprintln(tw, "FIELD\tTYPES\tSEGMENTS\tDOCS\tSAMPLES")
			for _, f := range resp.Fields {
				samples := f.Samples
				if len(samples) > 4 {
					samples = samples[:4]
				}
				fmt.Fprintf(tw, "%s\t%s\t%d\t%d\t%s\n",
					f.Name, strings.Join(f.Types, ","), f.SegmentCount, f.DocCount, strings.Join(samples, ", "))
			}
			return tw.Flush()
		},
	}
}

func newTailCmd(opts *cliOptions) *cobra.Command {
	var (
		service string
		kind    string
		minSev  int
		traceID string
		query   string
	)
	cmd := &cobra.Command{
		Use:   "tail",
		Short: "Stream newly ingested telemetry events in real time via SSE",
		RunE: func(cmd *cobra.Command, _ []string) error {
			params := url.Values{}
			if service != "" {
				params.Set("service", service)
			}
			if kind != "" {
				params.Set("kind", kind)
			}
			if minSev > 0 {
				params.Set("min_sev", strconv.Itoa(minSev))
			}
			if traceID != "" {
				params.Set("trace_id", traceID)
			}
			if query != "" {
				params.Set("q", query)
			}
			target := opts.url("/v1/tail")
			if enc := params.Encode(); enc != "" {
				target += "?" + enc
			}

			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()

			req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
			if err != nil {
				return err
			}
			req.Header.Set("Accept", "text/event-stream")
			if opts.token != "" {
				req.Header.Set("Authorization", "Bearer "+opts.token)
			}
			// Streaming SSE endpoints have no fixed wall-clock timeout.
			client := &http.Client{}
			resp, err := client.Do(req)
			if err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return err
			}
			defer resp.Body.Close()
			if resp.StatusCode < 200 || resp.StatusCode >= 300 {
				body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
				return fmt.Errorf("tail failed (HTTP %d): %s", resp.StatusCode, strings.TrimSpace(string(body)))
			}

			out := cmd.OutOrStdout()
			sc := bufio.NewScanner(resp.Body)
			sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
			eventName := ""
			for sc.Scan() {
				line := sc.Text()
				if line == "" {
					eventName = ""
					continue
				}
				if strings.HasPrefix(line, "event: ") {
					eventName = strings.TrimSpace(strings.TrimPrefix(line, "event: "))
					continue
				}
				if !strings.HasPrefix(line, "data: ") || eventName == "ready" {
					continue
				}
				payload := strings.TrimPrefix(line, "data: ")
				if opts.output == "json" {
					fmt.Fprintln(out, payload)
					continue
				}
				var ev struct {
					TimestampNS int64  `json:"timestamp_ns"`
					Kind        string `json:"kind"`
					Severity    uint8  `json:"severity"`
					Service     string `json:"service"`
					Body        string `json:"body"`
					TraceID     string `json:"trace_id"`
				}
				if err := json.Unmarshal([]byte(payload), &ev); err != nil {
					fmt.Fprintln(out, payload)
					continue
				}
				ts := time.Unix(0, ev.TimestampNS).UTC().Format(time.RFC3339)
				svc := ev.Service
				if svc == "" {
					svc = "-"
				}
				trace := ""
				if ev.TraceID != "" {
					short := ev.TraceID
					if len(short) > 12 {
						short = short[:12]
					}
					trace = " trace=" + short
				}
				fmt.Fprintf(out, "%s  %-6s sev=%-2d  %s  %s%s\n", ts, ev.Kind, ev.Severity, svc, ev.Body, trace)
			}
			if err := sc.Err(); err != nil && ctx.Err() == nil {
				return err
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&service, "service", "", "Filter by service substring")
	cmd.Flags().StringVar(&kind, "kind", "", "Filter by kind (log|span|metric|event)")
	cmd.Flags().IntVar(&minSev, "min-sev", 0, "Minimum severity (0..255)")
	cmd.Flags().StringVar(&traceID, "trace-id", "", "Filter by exact trace ID hex")
	cmd.Flags().StringVar(&query, "q", "", "Case-insensitive substring filter over service/body/attrs")
	return cmd
}

func newIngestCmd(opts *cliOptions) *cobra.Command {
	return &cobra.Command{
		Use:   "ingest [file|-]",
		Short: "Ingest JSON array or NDJSON events from a file or stdin",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			var (
				body []byte
				err  error
			)
			if len(args) == 0 || args[0] == "-" {
				body, err = io.ReadAll(cmd.InOrStdin())
			} else {
				body, err = os.ReadFile(args[0])
			}
			if err != nil {
				return err
			}
			data, code, err := opts.doJSON(http.MethodPost, "/v1/ingest", body, "application/x-ndjson", false)
			if err != nil {
				return err
			}
			if code < 200 || code >= 300 {
				return fmt.Errorf("ingest failed (HTTP %d): %s", code, strings.TrimSpace(string(data)))
			}
			_, _ = cmd.OutOrStdout().Write(append(bytes.TrimSpace(data), '\n'))
			return nil
		},
	}
}

func newAdminCmd(opts *cliOptions) *cobra.Command {
	admin := &cobra.Command{
		Use:   "admin",
		Short: "Execute cluster administration operations (flush, compact, rebalance, drain)",
	}

	simpleAdmin := func(use, short, path string) *cobra.Command {
		return &cobra.Command{
			Use:   use,
			Short: short,
			RunE: func(cmd *cobra.Command, _ []string) error {
				data, code, err := opts.doJSON(http.MethodPost, path, nil, "application/json", true)
				if err != nil {
					return err
				}
				if code < 200 || code >= 300 {
					return fmt.Errorf("%s failed (HTTP %d): %s", use, code, strings.TrimSpace(string(data)))
				}
				_, _ = cmd.OutOrStdout().Write(append(bytes.TrimSpace(data), '\n'))
				return nil
			},
		}
	}

	var targetShards int
	drainCmd := &cobra.Command{
		Use:   "drain",
		Short: "Drain virtual buckets off departing shards before scale-down",
		RunE: func(cmd *cobra.Command, _ []string) error {
			if targetShards < 1 {
				return fmt.Errorf("--target-shards must be >= 1")
			}
			payload, _ := json.Marshal(map[string]int{"target_shards": targetShards})
			data, code, err := opts.doJSON(http.MethodPost, "/v1/admin/drain", payload, "application/json", true)
			if err != nil {
				return err
			}
			if code < 200 || code >= 300 {
				return fmt.Errorf("drain failed (HTTP %d): %s", code, strings.TrimSpace(string(data)))
			}
			_, _ = cmd.OutOrStdout().Write(append(bytes.TrimSpace(data), '\n'))
			return nil
		},
	}
	drainCmd.Flags().IntVar(&targetShards, "target-shards", 0, "Target shard count after draining departing shards")

	var (
		tierAll       bool
		tierOlderThan time.Duration
	)
	tierCmd := &cobra.Command{
		Use:   "tier",
		Short: "Offload eligible immutable segments to cold object storage",
		RunE: func(cmd *cobra.Command, _ []string) error {
			var olderNS int64
			if !tierAll && tierOlderThan > 0 {
				olderNS = time.Now().Add(-tierOlderThan).UnixNano()
			}
			payload, _ := json.Marshal(map[string]any{
				"older_than_ns": olderNS,
				"force_all":     tierAll || tierOlderThan <= 0,
			})
			data, code, err := opts.doJSON(http.MethodPost, "/v1/admin/tier", payload, "application/json", true)
			if err != nil {
				return err
			}
			if code < 200 || code >= 300 {
				return fmt.Errorf("tier failed (HTTP %d): %s", code, strings.TrimSpace(string(data)))
			}
			_, _ = cmd.OutOrStdout().Write(append(bytes.TrimSpace(data), '\n'))
			return nil
		},
	}
	tierCmd.Flags().BoolVar(&tierAll, "all", false, "Offload all immutable segments regardless of age")
	tierCmd.Flags().DurationVar(&tierOlderThan, "older-than", 0, "Offload segments older than this duration (e.g. 24h)")

	admin.AddCommand(
		simpleAdmin("flush", "Flush memtables across all shards", "/v1/admin/flush"),
		simpleAdmin("compact", "Compact L0 segments across all shards", "/v1/admin/compact"),
		simpleAdmin("rebalance", "Rebalance virtual buckets and repair HA replicas", "/v1/admin/rebalance"),
		drainCmd,
		tierCmd,
	)
	return admin
}
