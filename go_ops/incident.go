package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

type incidentLifecycle struct {
	SchemaVersion  string `json:"schema_version"`
	GeneratedAt    string `json:"generated_at"`
	ScenarioID     string `json:"scenario_id"`
	ExecutionState string `json:"execution_status"`
	Investigation  struct {
		Verifier struct {
			Status           string   `json:"status"`
			EvidenceCoverage float64  `json:"evidence_coverage"`
			MissingEvidence  []string `json:"missing_evidence"`
		} `json:"verifier"`
		Hypotheses []struct {
			ID                 string   `json:"hypothesis_id"`
			Statement          string   `json:"statement"`
			Status             string   `json:"status"`
			Confidence         float64  `json:"confidence"`
			SupportingEvidence []string `json:"supporting_evidence"`
			Gaps               []string `json:"gaps"`
		} `json:"hypotheses"`
		RiskGate struct {
			Tier           string `json:"tier"`
			Decision       string `json:"decision"`
			Reason         string `json:"reason"`
			ExecutionState string `json:"execution_status"`
			Action         struct {
				Action string `json:"action"`
				Target string `json:"target"`
			} `json:"action"`
		} `json:"risk_gate"`
		EvidenceSummary struct {
			Records int      `json:"records"`
			Gaps    []string `json:"gaps"`
		} `json:"evidence_summary"`
	} `json:"investigation"`
	Approval struct {
		ApprovalID     string   `json:"approval_id"`
		Status         string   `json:"status"`
		Tier           string   `json:"tier"`
		Decision       string   `json:"decision"`
		Evidence       []string `json:"evidence_refs"`
		ExecutionState string   `json:"execution_status"`
	} `json:"approval"`
	Audit []struct {
		EventID string `json:"event_id"`
		Type    string `json:"event_type"`
		Time    string `json:"timestamp"`
		Summary string `json:"summary"`
	} `json:"audit"`
	Replay struct {
		ManifestID   string `json:"manifest_id"`
		ResultDigest string `json:"result_digest"`
	} `json:"replay"`
	Recovery struct {
		Status  string `json:"status"`
		Summary string `json:"summary"`
	} `json:"recovery"`
}

type incidentView struct {
	Lifecycle    incidentLifecycle
	ReplayStatus string
	SourcePath   string
}

func loadIncidentView(path string) (incidentView, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return incidentView{}, err
	}
	var lifecycle incidentLifecycle
	if err := json.Unmarshal(data, &lifecycle); err != nil {
		return incidentView{}, fmt.Errorf("decode lifecycle: %w", err)
	}
	if lifecycle.ScenarioID == "" {
		return incidentView{}, fmt.Errorf("%s: missing scenario_id", path)
	}
	replayStatus, err := readReplayStatus(filepath.Join(filepath.Dir(path), "replay.json"))
	if err != nil {
		return incidentView{}, err
	}
	return incidentView{Lifecycle: lifecycle, ReplayStatus: replayStatus, SourcePath: path}, nil
}

func readReplayStatus(path string) (string, error) {
	data, err := os.ReadFile(path)
	if errorsIsNotExist(err) {
		return "manifest_only", nil
	}
	if err != nil {
		return "", err
	}
	var replay struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal(data, &replay); err != nil {
		return "", fmt.Errorf("decode replay: %w", err)
	}
	if replay.Status == "" {
		return "manifest_only", nil
	}
	return replay.Status, nil
}

func renderIncidentText(view incidentView) string {
	lifecycle := view.Lifecycle
	var builder strings.Builder
	fmt.Fprintf(&builder, "incident=%s\n", lifecycle.ScenarioID)
	fmt.Fprintf(&builder, "generated_at=%s\n", lifecycle.GeneratedAt)
	fmt.Fprintf(&builder, "verifier=%s coverage=%.3f\n",
		lifecycle.Investigation.Verifier.Status,
		lifecycle.Investigation.Verifier.EvidenceCoverage,
	)
	fmt.Fprintf(&builder, "risk_gate=%s/%s action=%s target=%s\n",
		lifecycle.Investigation.RiskGate.Tier,
		lifecycle.Investigation.RiskGate.Decision,
		lifecycle.Investigation.RiskGate.Action.Action,
		lifecycle.Investigation.RiskGate.Action.Target,
	)
	fmt.Fprintf(&builder, "approval=%s tier=%s execution=%s\n",
		lifecycle.Approval.Status,
		lifecycle.Approval.Tier,
		lifecycle.Approval.ExecutionState,
	)
	fmt.Fprintf(&builder, "replay=%s manifest=%s\n", view.ReplayStatus, lifecycle.Replay.ManifestID)
	fmt.Fprintf(&builder, "remediation_execution=%s\n", lifecycle.ExecutionState)
	if len(lifecycle.Investigation.Verifier.MissingEvidence) > 0 {
		fmt.Fprintf(&builder, "missing_evidence=%s\n",
			strings.Join(lifecycle.Investigation.Verifier.MissingEvidence, ","))
	}
	builder.WriteString("hypotheses:\n")
	for _, hypothesis := range lifecycle.Investigation.Hypotheses {
		fmt.Fprintf(&builder, "- %s status=%s confidence=%.2f statement=%s evidence=%s gaps=%s\n",
			hypothesis.ID,
			hypothesis.Status,
			hypothesis.Confidence,
			hypothesis.Statement,
			strings.Join(hypothesis.SupportingEvidence, ","),
			strings.Join(hypothesis.Gaps, ","),
		)
	}
	builder.WriteString("audit:\n")
	for _, event := range lifecycle.Audit {
		fmt.Fprintf(&builder, "- %s %s %s\n", event.Time, event.Type, event.Summary)
	}
	return builder.String()
}

func incidentExitCode(view incidentView) int {
	if view.Lifecycle.Investigation.Verifier.Status != "PASS" {
		return 1
	}
	if view.Lifecycle.Approval.Status == "DENIED" {
		return 1
	}
	if view.Lifecycle.ExecutionState != "not_executed" {
		return 1
	}
	return 0
}

func runIncidentCommand(args []string) error {
	if len(args) < 1 || args[0] != "inspect" {
		return fmt.Errorf("usage: go_ops incident inspect <incident-id|lifecycle.json> [--format text|json]")
	}
	fs := flag.NewFlagSet("incident inspect", flag.ContinueOnError)
	format := fs.String("format", "text", "output format: text or json")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("incident inspect requires exactly one incident id or lifecycle path")
	}
	path, err := resolveIncidentPath(fs.Arg(0))
	if err != nil {
		return err
	}
	view, err := loadIncidentView(path)
	if err != nil {
		return err
	}
	if *format == "json" {
		output := struct {
			incidentView
			ReplayStatus string `json:"replay_status"`
		}{incidentView: view, ReplayStatus: view.ReplayStatus}
		data, err := json.MarshalIndent(output, "", "  ")
		if err != nil {
			return err
		}
		fmt.Println(string(data))
	} else if *format == "text" {
		fmt.Print(renderIncidentText(view))
	} else {
		return fmt.Errorf("unsupported format %q", *format)
	}
	if code := incidentExitCode(view); code != 0 {
		return fmt.Errorf("incident requires attention (verifier=%s approval=%s)",
			view.Lifecycle.Investigation.Verifier.Status, view.Lifecycle.Approval.Status)
	}
	return nil
}

func resolveIncidentPath(value string) (string, error) {
	if _, err := os.Stat(value); err == nil {
		return value, nil
	}
	path := filepath.Join("ops_copilot", "data", "incidents", value, "lifecycle.json")
	if _, err := os.Stat(path); err == nil {
		return path, nil
	}
	return "", fmt.Errorf("incident %q not found; pass a lifecycle JSON path or create %s", value, path)
}

func errorsIsNotExist(err error) bool {
	return os.IsNotExist(err)
}
