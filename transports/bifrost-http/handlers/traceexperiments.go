package handlers

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/bytedance/sonic"
	"github.com/fasthttp/router"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/logstore"
	"github.com/maximhq/bifrost/framework/traceingest"
	"github.com/maximhq/bifrost/transports/v2/bifrost-http/lib"
	"github.com/valyala/fasthttp"
)

// TraceExperimentSummary is what an experiment's traces add up to.
type TraceExperimentSummary struct {
	TraceCount    int                `json:"trace_count"`
	ErrorCount    int                `json:"error_count"`
	Scores        map[string]float64 `json:"scores"` // the mean of each score name across the traces that carry it
	AvgDurationMs float64            `json:"avg_duration_ms"`
	TotalTokens   int                `json:"total_tokens"`
	TotalCost     float64            `json:"total_cost"`
}

// summarizeTraceExperiment adds up the rollups of all of an experiment's traces. Each figure is one
// aggregate query, so the summary covers every trace and a trace written meanwhile is counted once
// or not at all, never twice.
func summarizeTraceExperiment(ctx context.Context, store logstore.TraceStore, projectID, experimentID string) (*TraceExperimentSummary, error) {
	filters := logstore.TraceFilters{ProjectIDs: []string{projectID}, ExperimentID: experimentID}
	stats, err := store.GetTraceStats(ctx, filters)
	if err != nil {
		return nil, err
	}
	scores, err := store.GetTraceScoreMeans(ctx, filters)
	if err != nil {
		return nil, err
	}
	return &TraceExperimentSummary{
		TraceCount: int(stats.TraceCount), ErrorCount: int(stats.ErrorTraceCount), Scores: scores,
		AvgDurationMs: stats.AvgDurationMs, TotalTokens: int(stats.TotalTokens), TotalCost: stats.TotalCost,
	}, nil
}

func init() {
	tracesHandlerExtensions = append(tracesHandlerExtensions, func(h *TracesHandler, r *router.Router, middlewares ...schemas.BifrostHTTPMiddleware) {
		r.GET("/api/traces/experiments", lib.ChainMiddlewares(h.listExperiments, middlewares...))
	})
	traceIngestAdapters = append(traceIngestAdapters, func(h *TraceIngestHandler, rt *router.Router, middlewares ...schemas.BifrostHTTPMiddleware) {
		// Langfuse: item.run() and item.link() attach a trace to a named run of a dataset.
		rt.POST(langfusePrefix+"/api/public/dataset-run-items", lib.ChainMiddlewares(h.langfuseCreateDatasetRunItem, middlewares...))
	})
}

// experimentPageSize is how many experiments one list request returns.
const experimentPageSize = 50

// listExperiments returns one page of the experiments SDKs registered, newest first, each with its
// summary. offset selects the page.
func (h *TracesHandler) listExperiments(ctx *fasthttp.RequestCtx) {
	storeCtx, cancel := h.storeContext()
	defer cancel()
	offset, ok := queryNonNegativeInt(ctx, "offset")
	if !ok {
		return
	}
	// One row past the page says whether another page follows.
	experiments, err := h.store.ListTraceExperiments(storeCtx, parseCommaSeparated(string(ctx.QueryArgs().Peek("project_ids"))), experimentPageSize+1, offset)
	if err != nil {
		h.fail(ctx, "list experiments", err)
		return
	}
	hasMore := len(experiments) > experimentPageSize
	if hasMore {
		experiments = experiments[:experimentPageSize]
	}
	type row struct {
		*logstore.TraceExperiment
		Summary *TraceExperimentSummary `json:"summary"`
	}
	rows := make([]row, 0, len(experiments))
	for _, experiment := range experiments {
		summary, err := summarizeTraceExperiment(storeCtx, h.store, experiment.ProjectID, experiment.ID)
		if err != nil {
			h.fail(ctx, "summarize experiment", err)
			return
		}
		rows = append(rows, row{TraceExperiment: experiment, Summary: summary})
	}
	SendJSON(ctx, map[string]any{"experiments": rows, "has_more": hasMore})
}

// registerExperiment records an experiment the first time an SDK names it. A failure is returned so
// the SDK retries: nothing recreates the experiment once its traces arrive. A project deleted since
// the request resolved it ends the registration with ErrProjectGone, and what was written is removed,
// since the delete may already have cleared the project's experiments.
func (h *TraceIngestHandler) registerExperiment(ctx context.Context, projectID, id, name, source, datasetName, description string) error {
	store := h.runtime.Store()
	if err := store.RegisterTraceExperiment(ctx, &logstore.TraceExperiment{ProjectID: projectID, ID: id, Name: name, Source: source, DatasetName: datasetName, Description: description}); err != nil {
		return err
	}
	if err := h.runtime.CheckProjectLive(ctx, projectID); err != nil {
		if errors.Is(err, traceingest.ErrProjectGone) {
			if cleanupErr := store.DeleteTraceExperiments(ctx, projectID); cleanupErr != nil {
				return cleanupErr
			}
		}
		return err
	}
	return nil
}

// langfuseCreateDatasetRunItem serves POST /api/public/dataset-run-items. A Langfuse dataset run is
// an experiment: the run is recorded by name and the trace is tagged with it, so the run's traces
// can be listed and summarised together.
func (h *TraceIngestHandler) langfuseCreateDatasetRunItem(ctx *fasthttp.RequestCtx) {
	principal, ok := h.datasetUser(ctx)
	if !ok {
		return
	}
	var body map[string]any
	if err := sonic.Unmarshal(ctx.PostBody(), &body); err != nil {
		langfuseError(ctx, fasthttp.StatusBadRequest, "invalid request body")
		return
	}
	runName, itemID, traceID := stringField(body, "runName"), stringField(body, "datasetItemId"), stringField(body, "traceId")
	if runName == "" || itemID == "" {
		langfuseError(ctx, fasthttp.StatusBadRequest, "runName and datasetItemId are required")
		return
	}
	// An observation is stored under its trace, so a link to one needs the trace's id too.
	if traceID == "" && stringField(body, "observationId") != "" {
		langfuseError(ctx, fasthttp.StatusBadRequest, "traceId is required with observationId")
		return
	}
	storeCtx, cancel := ingestContext()
	defer cancel()
	project, err := h.runtime.ResolveProject(storeCtx, principal, "")
	if err != nil {
		h.fail(ctx, err)
		return
	}
	// A Langfuse run belongs to a dataset, and the request names only the item: the run is keyed by
	// the dataset the item is stored in, so one run name in two datasets is two runs.
	runKey := runName
	if datasetID, err := h.datasets.RowDataset(storeCtx, itemID); err == nil && datasetID != "" {
		runKey = datasetID + "/" + runName
	} else if err != nil {
		h.fail(ctx, err)
		return
	}
	runID := traceingest.BraintrustObjectID("run", project.ID, runKey)
	if err := h.registerExperiment(storeCtx, project.ID, runID, runName, logstore.TraceSourceLangfuse, stringField(body, "datasetName"), stringField(body, "runDescription")); err != nil {
		h.fail(ctx, err)
		return
	}
	observationID := stringField(body, "observationId")
	if traceID != "" {
		// The trace is tagged on the span the run item names, else on its root. A trace whose root
		// is not known yet is tagged on the span that stands for the Langfuse trace object.
		spanID := observationID
		if spanID == "" {
			spanID = traceID
			trace, err := h.runtime.Store().FindTrace(storeCtx, project.ID, traceID)
			if err != nil && !errors.Is(err, logstore.ErrNotFound) {
				// A lookup that failed says nothing about the root: tagging the trace's own id
				// could create a partial span beside the real root.
				h.fail(ctx, err)
				return
			}
			if err == nil && trace.RootSpanID != "" {
				spanID = trace.RootSpanID
			}
		}
		tag := &traceingest.SpanPart{TraceID: traceID, SpanID: spanID, IsMerge: true, ExperimentID: runID, Metadata: map[string]any{"dataset_item_id": itemID}}
		if err := h.runtime.Ingest(storeCtx, principal, project, logstore.TraceSourceLangfuse, []*traceingest.SpanPart{tag}); err != nil {
			h.fail(ctx, err)
			return
		}
	}
	now := langfuseTimestamp(time.Now())
	item := map[string]any{
		"id": strings.TrimPrefix(runID, "run-") + "-" + itemID, "datasetRunId": runID, "datasetRunName": runName, "datasetItemId": itemID,
		"traceId": traceID, "observationId": nil, "createdAt": now, "updatedAt": now,
	}
	if observationID != "" {
		item["observationId"] = observationID
	}
	SendJSON(ctx, item)
}
