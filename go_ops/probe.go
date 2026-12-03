package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

type probeTarget struct {
	Name string `json:"name"`
	URL  string `json:"url"`
}

type probeResult struct {
	Name       string `json:"name"`
	URL        string `json:"url"`
	OK         bool   `json:"ok"`
	StatusCode int    `json:"status_code,omitempty"`
	LatencyMS  int64  `json:"latency_ms"`
	Error      string `json:"error,omitempty"`
}

type prober struct {
	Client      *http.Client
	Timeout     time.Duration
	MaxParallel int
}

func (p prober) run(targets []probeTarget) []probeResult {
	maxParallel := p.MaxParallel
	if maxParallel <= 0 {
		maxParallel = 4
	}
	sem := make(chan struct{}, maxParallel)
	results := make(chan probeResult, len(targets))
	var wg sync.WaitGroup

	for _, target := range targets {
		target := target
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			results <- p.probeOne(target)
		}()
	}
	wg.Wait()
	close(results)

	resultByName := make(map[string]probeResult, len(targets))
	for result := range results {
		resultByName[result.Name] = result
	}
	ordered := make([]probeResult, 0, len(targets))
	for _, target := range targets {
		ordered = append(ordered, resultByName[target.Name])
	}
	return ordered
}

func (p prober) probeOne(target probeTarget) probeResult {
	timeout := p.Timeout
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target.URL, nil)
	if err != nil {
		return probeResult{Name: target.Name, URL: target.URL, Error: err.Error()}
	}
	started := time.Now()
	response, err := p.Client.Do(request)
	latency := time.Since(started).Milliseconds()
	if err != nil {
		return probeResult{
			Name:      target.Name,
			URL:       target.URL,
			LatencyMS: latency,
			Error:     err.Error(),
		}
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 1024))
	ok := response.StatusCode >= 200 && response.StatusCode < 300
	result := probeResult{
		Name:       target.Name,
		URL:        target.URL,
		OK:         ok,
		StatusCode: response.StatusCode,
		LatencyMS:  latency,
	}
	if !ok {
		result.Error = response.Status
	}
	return result
}

func defaultProbeTargets(api, prometheus, alertmanager, kafkaExporter string) []probeTarget {
	return []probeTarget{
		{Name: "api", URL: strings.TrimRight(api, "/") + "/ready"},
		{Name: "prometheus", URL: strings.TrimRight(prometheus, "/") + "/-/healthy"},
		{Name: "alertmanager", URL: strings.TrimRight(alertmanager, "/") + "/-/healthy"},
		{Name: "kafka-exporter", URL: strings.TrimRight(kafkaExporter, "/") + "/metrics"},
	}
}

func renderProbeText(results []probeResult) string {
	var builder strings.Builder
	for _, result := range results {
		state := "OK"
		if !result.OK {
			state = "FAIL"
		}
		code := ""
		if result.StatusCode != 0 {
			code = fmt.Sprintf(" status=%d", result.StatusCode)
		}
		errorText := ""
		if result.Error != "" {
			errorText = " error=" + result.Error
		}
		fmt.Fprintf(&builder, "%-15s %-4s %4dms%s%s\n",
			result.Name, state, result.LatencyMS, code, errorText)
	}
	return builder.String()
}

func runProbeCommand(args []string) error {
	fs := flag.NewFlagSet("probe", flag.ContinueOnError)
	api := fs.String("api-url", "http://localhost:8000", "API base URL")
	prometheus := fs.String("prometheus-url", "http://localhost:9090", "Prometheus base URL")
	alertmanager := fs.String("alertmanager-url", "http://localhost:9093", "Alertmanager base URL")
	kafkaExporter := fs.String(
		"kafka-exporter-url",
		"http://localhost:9308",
		"kafka-exporter base URL",
	)
	timeout := fs.Duration("timeout", 3*time.Second, "per-probe timeout")
	format := fs.String("format", "text", "output format: text or json")
	parallel := fs.Int("max-parallel", 4, "maximum concurrent probes")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("probe accepts no positional arguments")
	}
	results := prober{
		Client:      &http.Client{},
		Timeout:     *timeout,
		MaxParallel: *parallel,
	}.run(defaultProbeTargets(*api, *prometheus, *alertmanager, *kafkaExporter))
	allOK := true
	for _, result := range results {
		allOK = allOK && result.OK
	}
	switch *format {
	case "json":
		output := struct {
			OK      bool          `json:"ok"`
			Results []probeResult `json:"results"`
		}{OK: allOK, Results: results}
		data, err := json.MarshalIndent(output, "", "  ")
		if err != nil {
			return err
		}
		fmt.Println(string(data))
	case "text":
		fmt.Print(renderProbeText(results))
	default:
		return fmt.Errorf("unsupported format %q", *format)
	}
	if !allOK {
		return fmt.Errorf("one or more probes failed")
	}
	return nil
}
