package main

import (
	"strings"
	"testing"
)

func TestLoadIncidentViewAndRenderText(t *testing.T) {
	view, err := loadIncidentView("testdata/lifecycle.json")
	if err != nil {
		t.Fatalf("load incident: %v", err)
	}
	if view.Lifecycle.ScenarioID != "redis-hot-key-api-latency" {
		t.Fatalf("unexpected scenario ID %q", view.Lifecycle.ScenarioID)
	}
	if view.ReplayStatus != "consistent" {
		t.Fatalf("unexpected replay status %q", view.ReplayStatus)
	}
	text := renderIncidentText(view)
	for _, want := range []string{
		"incident=redis-hot-key-api-latency",
		"verifier=PASS",
		"risk_gate=T2/ask",
		"approval=PENDING",
		"replay=consistent",
		"remediation_execution=not_executed",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("rendered incident missing %q:\n%s", want, text)
		}
	}
	if code := incidentExitCode(view); code != 0 {
		t.Fatalf("expected successful incident exit code, got %d", code)
	}
}

func TestIncidentExitCodeFailsClosed(t *testing.T) {
	view, err := loadIncidentView("testdata/lifecycle.json")
	if err != nil {
		t.Fatalf("load incident: %v", err)
	}
	view.Lifecycle.Investigation.Verifier.Status = "INSUFFICIENT_EVIDENCE"
	if code := incidentExitCode(view); code != 1 {
		t.Fatalf("expected verifier failure exit code, got %d", code)
	}
	view.Lifecycle.Investigation.Verifier.Status = "PASS"
	view.Lifecycle.Approval.Status = "DENIED"
	if code := incidentExitCode(view); code != 1 {
		t.Fatalf("expected denied approval exit code, got %d", code)
	}
}
