package jobcenter

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/GlassJob/job-executor-go/protocol"
)

func TestLogRegisterAck(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{
		Level: slog.LevelDebug,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if a.Key == slog.TimeKey {
				return slog.Attr{}
			}
			return a
		},
	}))

	declared := "0 * * * * *"
	effective := "0 */5 * * * *"
	overwritten := false
	ack := protocol.RegisterResponse{
		AcceptedJobs: []protocol.AcceptedJob{
			{
				JobCode:       "demo.hello",
				JobID:         "018f4444-4444-7000-8000-000000000001",
				DeclaredCron:  &declared,
				EffectiveCron: &effective,
				Overwritten:   &overwritten,
			},
			{
				JobCode: "demo.other",
				JobID:   "018f4444-4444-7000-8000-000000000002",
			},
		},
		Warnings: []protocol.JobIssue{{
			JobCode: "demo.hello",
			Code:    "DEFAULT_CRON_CONFLICT",
			Message: "schedule default cron in db=\"0 */5 * * * *\" reported=\"0 * * * * *\"; not overwritten",
		}},
	}

	logRegisterAck(log, ack)
	got := buf.String()
	if !strings.Contains(got, "msg=\"register cron\"") {
		t.Fatalf("missing register cron log:\n%s", got)
	}
	if !strings.Contains(got, "job_code=demo.hello") {
		t.Fatalf("missing job_code:\n%s", got)
	}
	if !strings.Contains(got, "declared_cron=\"0 * * * * *\"") {
		t.Fatalf("missing declared_cron:\n%s", got)
	}
	if !strings.Contains(got, "effective_cron=\"0 */5 * * * *\"") {
		t.Fatalf("missing effective_cron:\n%s", got)
	}
	if !strings.Contains(got, "overwritten=false") {
		t.Fatalf("missing overwritten=false:\n%s", got)
	}
	if strings.Contains(got, "job_code=demo.other") {
		t.Fatalf("logged job without cron fields:\n%s", got)
	}
	if !strings.Contains(got, "msg=\"register warning\"") {
		t.Fatalf("missing register warning:\n%s", got)
	}
	if !strings.Contains(got, "code=DEFAULT_CRON_CONFLICT") {
		t.Fatalf("missing warning code:\n%s", got)
	}
}

func TestLogRegisterAckIgnoresJobsWithoutCronFields(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, nil))
	logRegisterAck(log, protocol.RegisterResponse{
		AcceptedJobs: []protocol.AcceptedJob{{JobCode: "demo.hello"}},
	})
	if buf.Len() != 0 {
		t.Fatalf("expected no logs, got %q", buf.String())
	}
}
