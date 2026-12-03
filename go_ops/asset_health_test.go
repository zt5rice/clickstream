package main

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
)

func TestBuildAssetHealthViewUsesWorstCheckStatus(t *testing.T) {
	registry, err := loadAssetRegistry("testdata/asset-registry.json")
	if err != nil {
		t.Fatalf("load registry: %v", err)
	}
	snapshot, err := loadHealthSnapshot("testdata/health-snapshot.healthy.json")
	if err != nil {
		t.Fatalf("load snapshot: %v", err)
	}
	view := buildAssetHealthView(registry, snapshot)
	if view.Overall != "HEALTHY" {
		t.Fatalf("unexpected overall status %q", view.Overall)
	}
	if len(view.Assets) != 10 {
		t.Fatalf("expected 10 assets, got %d", len(view.Assets))
	}
	if !strings.Contains(renderAssetHealthText(view), "asset-health snapshot=") {
		t.Fatalf("text view is missing header: %s", renderAssetHealthText(view))
	}

	snapshot.Checks[0].Status = "DEGRADED"
	degraded := buildAssetHealthView(registry, snapshot)
	if degraded.Overall != "DEGRADED" {
		t.Fatalf("expected degraded overall, got %q", degraded.Overall)
	}
}

func TestAssetHealthCommandExitBehavior(t *testing.T) {
	args := []string{
		"--snapshot", "testdata/health-snapshot.healthy.json",
		"--registry", "testdata/asset-registry.json",
		"--format", "json",
	}
	if err := runAssetHealthCommand(args); err != nil {
		t.Fatalf("healthy command failed: %v", err)
	}

	snapshot, err := loadHealthSnapshot("testdata/health-snapshot.healthy.json")
	if err != nil {
		t.Fatalf("load snapshot: %v", err)
	}
	snapshot.Checks[0].Status = "FAILED"
	data, err := json.Marshal(snapshot)
	if err != nil {
		t.Fatalf("marshal snapshot: %v", err)
	}
	temp, err := os.CreateTemp(t.TempDir(), "health-*.json")
	if err != nil {
		t.Fatalf("create temp: %v", err)
	}
	if _, err := temp.Write(data); err != nil {
		t.Fatalf("write temp: %v", err)
	}
	if err := temp.Close(); err != nil {
		t.Fatalf("close temp: %v", err)
	}
	args[1] = temp.Name()
	if err := runAssetHealthCommand(args); err == nil {
		t.Fatal("expected non-healthy asset command to fail")
	}
}
