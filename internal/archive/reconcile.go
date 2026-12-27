package archive

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"market-ticker-service/internal/domain"
)

type CoverageSource interface {
	WalkArchiveCoverage(context.Context, func(domain.Snapshot) error) error
}

type CoverageReport struct {
	Checked  int64
	Verified int64
	Failed   int64
}

func (a *Archive) Reconcile(
	ctx context.Context,
	source CoverageSource,
) (CoverageReport, error) {
	var report CoverageReport

	err := source.WalkArchiveCoverage(ctx, func(candle domain.Snapshot) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		report.Checked++

		check, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := a.Verify(check, candle)
		cancel()

		if err != nil {
			report.Failed++

			slog.Warn("archive verification failed",
				"interval", candle.Interval,
				"start", candle.OpenTime,
				"revision", candle.Revision,
				"error", err,
			)

			return nil
		}

		report.Verified++
		return nil
	})

	if err != nil {
		return report, err
	}

	if report.Failed > 0 {
		return report, fmt.Errorf("%d archive coverage checks failed", report.Failed)
	}

	return report, nil
}
