package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
)

var healthStatusRank = map[string]int{
	"HEALTHY":  1,
	"DEGRADED": 2,
	"STALE":    3,
	"UNKNOWN":  4,
	"FAILED":   5,
}

type healthSnapshot struct {
	SchemaVersion   string        `json:"schema_version"`
	SnapshotID      string        `json:"snapshot_id"`
	GeneratedAt     string        `json:"generated_at"`
	RegistryVersion string        `json:"registry_version"`
	Checks          []healthCheck `json:"checks"`
}

type healthCheck struct {
	AssetID     string `json:"asset_id"`
	CheckID     string `json:"check_id"`
	Status      string `json:"status"`
	EvidenceRef string `json:"evidence_ref"`
}

type assetRegistry struct {
	Assets []assetRecord `json:"assets"`
}

type assetRecord struct {
	AssetID     string   `json:"asset_id"`
	DisplayName string   `json:"display_name"`
	Layer       string   `json:"layer"`
	Upstream    []string `json:"upstream"`
	Downstream  []string `json:"downstream"`
}

type assetHealth struct {
	AssetID          string   `json:"asset_id"`
	DisplayName      string   `json:"display_name"`
	Layer            string   `json:"layer"`
	Status           string   `json:"status"`
	CheckCount       int      `json:"check_count"`
	NonHealthyChecks int      `json:"non_healthy_checks"`
	Upstream         []string `json:"upstream"`
	Downstream       []string `json:"downstream"`
	EvidenceRefs     []string `json:"evidence_refs"`
}

type assetHealthView struct {
	SnapshotID      string        `json:"snapshot_id"`
	GeneratedAt     string        `json:"generated_at"`
	RegistryVersion string        `json:"registry_version"`
	Overall         string        `json:"overall"`
	Assets          []assetHealth `json:"assets"`
}

func loadHealthSnapshot(path string) (healthSnapshot, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return healthSnapshot{}, err
	}
	var snapshot healthSnapshot
	if err := json.Unmarshal(data, &snapshot); err != nil {
		return healthSnapshot{}, fmt.Errorf("decode health snapshot: %w", err)
	}
	if snapshot.SnapshotID == "" {
		return healthSnapshot{}, fmt.Errorf("%s: missing snapshot_id", path)
	}
	return snapshot, nil
}

func loadAssetRegistry(path string) (assetRegistry, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return assetRegistry{}, err
	}
	var registry assetRegistry
	if err := json.Unmarshal(data, &registry); err != nil {
		return assetRegistry{}, fmt.Errorf("decode asset registry: %w", err)
	}
	if len(registry.Assets) == 0 {
		return assetRegistry{}, fmt.Errorf("%s: registry contains no assets", path)
	}
	return registry, nil
}

func buildAssetHealthView(registry assetRegistry, snapshot healthSnapshot) assetHealthView {
	checksByAsset := make(map[string][]healthCheck)
	for _, check := range snapshot.Checks {
		checksByAsset[check.AssetID] = append(checksByAsset[check.AssetID], check)
	}
	assets := make([]assetHealth, 0, len(registry.Assets))
	overall := "HEALTHY"
	for _, asset := range registry.Assets {
		checks := checksByAsset[asset.AssetID]
		status := "UNKNOWN"
		nonHealthy := 0
		evidenceRefs := make([]string, 0, len(checks))
		for index, check := range checks {
			if index == 0 {
				status = check.Status
			}
			evidenceRefs = append(evidenceRefs, check.EvidenceRef)
			if healthStatusRank[check.Status] > healthStatusRank[status] {
				status = check.Status
			}
			if check.Status != "HEALTHY" {
				nonHealthy++
			}
		}
		if healthStatusRank[status] > healthStatusRank[overall] {
			overall = status
		}
		assets = append(assets, assetHealth{
			AssetID:          asset.AssetID,
			DisplayName:      asset.DisplayName,
			Layer:            asset.Layer,
			Status:           status,
			CheckCount:       len(checks),
			NonHealthyChecks: nonHealthy,
			Upstream:         asset.Upstream,
			Downstream:       asset.Downstream,
			EvidenceRefs:     evidenceRefs,
		})
	}
	return assetHealthView{
		SnapshotID:      snapshot.SnapshotID,
		GeneratedAt:     snapshot.GeneratedAt,
		RegistryVersion: snapshot.RegistryVersion,
		Overall:         overall,
		Assets:          assets,
	}
}

func renderAssetHealthText(view assetHealthView) string {
	var builder strings.Builder
	fmt.Fprintf(&builder, "asset-health snapshot=%s generated_at=%s overall=%s\n",
		view.SnapshotID, view.GeneratedAt, view.Overall)
	builder.WriteString("ASSET\tSTATUS\tCHECKS\tNON_HEALTHY\tUPSTREAM\tDOWNSTREAM\n")
	for _, asset := range view.Assets {
		fmt.Fprintf(&builder, "%s\t%s\t%d\t%d\t%s\t%s\n",
			asset.AssetID,
			asset.Status,
			asset.CheckCount,
			asset.NonHealthyChecks,
			strings.Join(asset.Upstream, ","),
			strings.Join(asset.Downstream, ","),
		)
	}
	return builder.String()
}

func runAssetHealthCommand(args []string) error {
	fs := flag.NewFlagSet("asset-health", flag.ContinueOnError)
	snapshotPath := fs.String("snapshot", "ops_copilot/data/health-snapshot.json", "health snapshot JSON")
	registryPath := fs.String("registry", "ops_copilot/registry/asset_registry.json", "asset registry JSON")
	format := fs.String("format", "text", "output format: text or json")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("asset-health accepts no positional arguments")
	}
	registry, err := loadAssetRegistry(*registryPath)
	if err != nil {
		return err
	}
	snapshot, err := loadHealthSnapshot(*snapshotPath)
	if err != nil {
		return err
	}
	view := buildAssetHealthView(registry, snapshot)
	switch *format {
	case "json":
		data, err := json.MarshalIndent(view, "", "  ")
		if err != nil {
			return err
		}
		fmt.Println(string(data))
	case "text":
		fmt.Print(renderAssetHealthText(view))
	default:
		return fmt.Errorf("unsupported format %q", *format)
	}
	if view.Overall != "HEALTHY" {
		return fmt.Errorf("asset health is %s", view.Overall)
	}
	return nil
}
