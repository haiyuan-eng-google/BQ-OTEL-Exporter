// Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package bigqueryexporter // import "github.com/GoogleCloudPlatform/BQ-OTEL-Exporter"

import (
	"context"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/diag"
	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/metadata"
	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/protoenc"
	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/schema"
	"github.com/GoogleCloudPlatform/BQ-OTEL-Exporter/internal/transform"
)

type metricsExporter struct {
	*signalExporter
}

func newMetricsExporter(set component.TelemetrySettings, cfg *Config) (*metricsExporter, error) {
	if cfg == nil {
		return nil, errUnexpectedConfigType
	}
	tel, err := metadata.NewTelemetry(set.MeterProvider)
	if err != nil {
		return nil, err
	}
	se := newSignalExporter(set, cfg, cfg.Metrics.Table, schema.MetricsTableSchema())
	se.tel = tel
	return &metricsExporter{se}, nil
}

func (e *metricsExporter) start(ctx context.Context, host component.Host) error {
	return e.signalExporter.start(ctx, host)
}

func (e *metricsExporter) shutdown(ctx context.Context) error {
	return e.signalExporter.shutdown(ctx)
}

func (e *metricsExporter) pushMetricsData(ctx context.Context, md pmetric.Metrics) error {
	opID := diag.OperationID()

	var (
		encoded        [][]byte
		pointIndex     []int
		rejects        []transform.Rejection
		drops          []transform.QuarantineEntry
		rowToPoint     []int
		candidateCells []int
	)
	if wireEnc, ok := e.enc.(*protoenc.Encoder); ok && wireEnc.SupportsStreaming(schema.SignalMetrics) {
		encoded, pointIndex, rejects, drops = transform.StreamMetricRows(md, e.opts, e.cfg.Write.MaxRowBytes, wireEnc)
		e.recordRejections(ctx, rejects, opID)
		e.recordEncodeDrops(ctx, drops, opID)
		candidateCells = pointIndex
		if len(drops) > 0 {
			dropIdx := make([]int, len(drops))
			for i, d := range drops {
				dropIdx[i] = d.Index
			}
			candidateCells = mergeSortedIndices(pointIndex, dropIdx)
		}
	} else {
		rows, rj := transform.MetricRows(md, e.opts)
		rejects = rj
		e.recordRejections(ctx, rejects, opID)

		var keptIndex []int
		encoded, keptIndex, drops = e.encodeRows(ctx, rows, opID)

		pointIndex = make([]int, len(keptIndex))
		rowToPoint = rowPositionToRecordIndex(len(rows), rejects)
		for i, ri := range keptIndex {
			pointIndex[i] = rowToPoint[ri]
		}
		candidateCells = rowToPoint
	}

	decision := e.appendEncoded(ctx, encoded, pointIndex, opID)
	if e.quarantine != nil {
		entries := quarantineEntries(rejects, drops, rowToPoint, decision.rowErrors)
		if len(entries) > 0 {
			qCtx, cancel := e.quarantineContext(ctx)
			qOpts := e.opts
			qOpts.Context = qCtx
			e.writeQuarantine(qCtx, entries, transform.MetricQuarantineRows(md, entries, qOpts), opID)
			cancel()
		}
	}
	if decision.err == nil {
		return nil
	}
	if decision.permanent {
		return consumererror.NewPermanent(decision.err)
	}
	if len(decision.retryableIndices) == 0 {
		return decision.err
	}
	candidates := validRecordIndices(candidateCells, decision.rowErrors)
	mdForPeers := md
	if e.opts.Redactor != nil && len(decision.retryableIndices) > 0 {
		// Peer fingerprints must see the post-redaction content that MetricRows
		// hashed, without firing OnRedact twice or mutating the unredacted retry payload.
		mdForPeers = e.opts.Redactor.CloneMetrics(md)
	}
	retry := transform.PreserveMetricOrdinalPeersForContract(mdForPeers, candidates, decision.retryableIndices, e.opts.Contract)
	return consumererror.NewMetrics(decision.err, transform.SelectMetrics(md, retry))
}
